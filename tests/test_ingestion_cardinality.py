"""Ingestion: composite-FK grouping, structural cardinality, and ``DatasetField.unique``."""

from __future__ import annotations

import tempfile
from pathlib import Path
from typing import Any, cast

import pytest
import sqlalchemy as sa

from slayer.core.enums import RelationshipCardinality
from slayer.core.models import DatasourceConfig
from slayer.live_schema import ingestion
from slayer.live_schema.ingestion import (
    _generate_relationships,
    _is_cross_schema_fk,
    ingest_datasource_idempotent,
)
from slayer.live_schema.schema_drift import IdempotentIngestResult
from slayer.database.client import DelegatingSqlClient, SlayerSQLClient, SqlClient
from slayer.sql.dialects import PostgresDialect, SqliteDialect, TableKeys
from slayer.sql.dialects.base import SqlDialect
from slayer.sql.dialects.reflection import ObjectListing, ReflectedForeignKey, SchemaLocation, TableLocation
from slayer.storage.sqlite_conn import transaction
from slayer.storage.yaml_storage import YAMLStorage
from tests._engine_helpers import disposable_engine
from slayer.core.models import SlayerDataset


async def _ingest(*, datasource: DatasourceConfig, **kwargs: Any) -> IdempotentIngestResult:
    client = SlayerSQLClient(datasource=datasource)
    try:
        return await ingest_datasource_idempotent(datasource=datasource, client=client, **kwargs)
    finally:
        await client.aclose()
        client.close()


class _KeysInspector:
    """Inspector double: a fixed PK and index list, no FKs or UNIQUE constraints."""

    def __init__(self, *, pk: object = None, indexes: list[dict] | None = None) -> None:
        self._pk = {"constrained_columns": []} if pk is None else pk
        self._indexes = indexes or []

    def get_pk_constraint(self, table_name, schema=None):
        if isinstance(self._pk, Exception):
            raise self._pk
        return self._pk

    def get_foreign_keys(self, table_name, schema=None):
        return []

    def get_unique_constraints(self, table_name, schema=None):
        return []

    def get_indexes(self, table_name, schema=None):
        return self._indexes


def _base_keys(inspector: _KeysInspector) -> TableKeys:
    """The base key hook over an empty SQLite database (its catalog PK fallback finds nothing)."""
    with disposable_engine("sqlite://") as engine, engine.connect() as conn:
        return SqlDialect().reflect_table_keys(
            connection=conn, inspector=cast(sa.engine.Inspector, inspector),
            table="t", schema=None, catalog=None,
        )


@pytest.fixture
def workspace():
    tmp = tempfile.TemporaryDirectory()
    try:
        yield Path(tmp.name)
    finally:
        tmp.cleanup()


def _create_schema(db_path: str) -> None:
    with transaction(db_path) as conn:
        conn.executescript(
            """
            CREATE TABLE customers (
                id INTEGER PRIMARY KEY,
                email TEXT UNIQUE,
                region TEXT NOT NULL
            );
            CREATE TABLE orders (
                id INTEGER PRIMARY KEY,
                amount REAL NOT NULL,
                customer_id INTEGER REFERENCES customers(id)
            );
            -- one-to-one: the FK source column is itself the PK.
            CREATE TABLE user_profiles (
                customer_id INTEGER PRIMARY KEY REFERENCES customers(id),
                bio TEXT
            );
            -- composite FK target.
            CREATE TABLE org_units (
                org_id INTEGER,
                code TEXT,
                name TEXT NOT NULL,
                PRIMARY KEY (org_id, code)
            );
            CREATE TABLE memberships (
                id INTEGER PRIMARY KEY,
                org_id INTEGER,
                code TEXT,
                FOREIGN KEY (org_id, code) REFERENCES org_units(org_id, code)
            );
            -- one-to-one via a non-PK UNIQUE source column.
            CREATE TABLE accounts (
                id INTEGER PRIMARY KEY,
                customer_id INTEGER UNIQUE REFERENCES customers(id),
                balance REAL
            );
            INSERT INTO customers VALUES (1, 'a@x.com', 'US'), (2, 'b@x.com', 'EU');
            INSERT INTO orders VALUES (1, 100.0, 1), (2, 50.0, 1);
            INSERT INTO user_profiles VALUES (1, 'hi'), (2, 'yo');
            INSERT INTO org_units VALUES (1, 'A', 'Alpha'), (1, 'B', 'Beta');
            INSERT INTO memberships VALUES (1, 1, 'A'), (2, 1, 'A');
            INSERT INTO accounts VALUES (1, 1, 10.0), (2, 2, 20.0);
            """
        )


async def _setup(workspace: Path) -> tuple[YAMLStorage, DatasourceConfig, str]:
    db_path = str(workspace / "live.db")
    _create_schema(db_path)
    storage = YAMLStorage(base_dir=str(workspace / "storage"))
    ds = DatasourceConfig(name="ds", type="sqlite", database=db_path)
    await storage.save_datasource(ds)
    await _ingest(datasource=ds, storage=storage)
    return storage, ds, db_path


def _relationship_to(dataset: SlayerDataset, target: str):
    return [j for j in dataset.relationships if j.to == target]


# ---------------------------------------------------------------------------
# Composite-FK fix
# ---------------------------------------------------------------------------


class TestCompositeFk:
    async def test_composite_fk_becomes_single_join_with_all_pairs(
        self, workspace: Path
    ) -> None:
        storage, _, _ = await _setup(workspace)
        mem = await storage.get_dataset("memberships", data_source="ds")
        assert mem is not None
        org_joins = _relationship_to(mem, "org_units")
        # Exactly ONE relationship, carrying BOTH key pairs — not two single-col relationships.
        assert len(org_joins) == 1
        assert {tuple(p) for p in org_joins[0].column_pairs} == {
            ("org_id", "org_id"),
            ("code", "code"),
        }

    async def test_generate_joins_groups_composite_fk(self, workspace: Path) -> None:
        db_path = str(workspace / "live.db")
        _create_schema(db_path)
        client = SlayerSQLClient(datasource=DatasourceConfig(name="ds", type="sqlite", database=db_path))
        try:
            table_set = {
                "customers",
                "orders",
                "user_profiles",
                "org_units",
                "memberships",
            }
            joins = await _generate_relationships(
                client=client,
                source_table="memberships",
                schema=None,
                table_set=table_set,
            )
            org_joins = [j for j in joins if j.to == "org_units"]
            assert len(org_joins) == 1
            assert {tuple(p) for p in org_joins[0].column_pairs} == {
                ("org_id", "org_id"),
                ("code", "code"),
            }
        finally:
            await client.aclose()
            client.close()


    async def test_a_scan_reads_the_default_schema_once(self, workspace: Path) -> None:
        db_path = str(workspace / "live.db")
        _create_schema(db_path)
        client = _CountsDefaultSchema(SlayerSQLClient(datasource=DatasourceConfig(name="ds", type="sqlite", database=db_path)))
        try:
            models = await ingestion.ingest_datasource_async(client.datasource, client=client)
        finally:
            await client.aclose()
            client.close()
        assert len(models) > 1
        assert client.default_schema_reads <= 2  # scope resolution + one per scanned schema


    async def test_a_failed_scan_read_falls_back_to_per_object_reads(self, workspace: Path) -> None:
        db_path = str(workspace / "live.db")
        _create_schema(db_path)
        client = _FailsFirstScanRead(SlayerSQLClient(datasource=DatasourceConfig(name="ds", type="sqlite", database=db_path)))
        try:
            models = await ingestion.ingest_datasource_async(client.datasource, client=client)
        finally:
            await client.aclose()
            client.close()
        assert client.failed
        assert {m.name for m in models} >= {"customers", "orders", "memberships"}


class _FailsFirstScanRead(DelegatingSqlClient):
    """Fails the first default-schema read issued after the object listing."""

    def __init__(self, inner: SqlClient) -> None:
        super().__init__(inner)
        self.listed = False
        self.failed = False

    async def list_schema_objects(self, location: SchemaLocation | None) -> ObjectListing:
        self.listed = True
        return await self.inner.list_schema_objects(location)

    async def default_schema(self) -> str | None:
        if self.listed and not self.failed:
            self.failed = True
            raise RuntimeError("transient metadata failure")
        return await self.inner.default_schema()


class _CountsDefaultSchema(DelegatingSqlClient):
    def __init__(self, inner: SqlClient) -> None:
        super().__init__(inner)
        self.default_schema_reads = 0

    async def default_schema(self) -> str | None:
        self.default_schema_reads += 1
        return await self.inner.default_schema()


# ---------------------------------------------------------------------------
# Structural cardinality inference
# ---------------------------------------------------------------------------


class TestStructuralCardinality:
    async def test_fk_join_defaults_many_to_one(self, workspace: Path) -> None:
        storage, _, _ = await _setup(workspace)
        orders = await storage.get_dataset("orders", data_source="ds")
        assert orders is not None
        j = _relationship_to(orders, "customers")[0]
        assert j.cardinality is RelationshipCardinality.MANY_TO_ONE

    async def test_pk_source_fk_join_is_one_to_one(self, workspace: Path) -> None:
        storage, _, _ = await _setup(workspace)
        profiles = await storage.get_dataset("user_profiles", data_source="ds")
        assert profiles is not None
        j = _relationship_to(profiles, "customers")[0]
        # user_profiles.customer_id is the PK (source unique) and customers.id is
        # the PK (target unique) => one_to_one.
        assert j.cardinality is RelationshipCardinality.ONE_TO_ONE

    async def test_composite_fk_join_many_to_one(self, workspace: Path) -> None:
        storage, _, _ = await _setup(workspace)
        mem = await storage.get_dataset("memberships", data_source="ds")
        assert mem is not None
        j = _relationship_to(mem, "org_units")[0]
        assert j.cardinality is RelationshipCardinality.MANY_TO_ONE

    async def test_non_pk_unique_source_fk_is_one_to_one(
        self, workspace: Path
    ) -> None:
        # accounts.customer_id is a non-PK UNIQUE column referencing the
        # customers PK => both sides unique => one_to_one.
        storage, _, _ = await _setup(workspace)
        accounts = await storage.get_dataset("accounts", data_source="ds")
        assert accounts is not None
        j = _relationship_to(accounts, "customers")[0]
        assert j.cardinality is RelationshipCardinality.ONE_TO_ONE


# ---------------------------------------------------------------------------
# DatasetField.unique population
# ---------------------------------------------------------------------------


class TestColumnUnique:
    async def test_unique_constraint_sets_unique_flag(self, workspace: Path) -> None:
        storage, _, _ = await _setup(workspace)
        customers = await storage.get_dataset("customers", data_source="ds")
        assert customers is not None
        email = next(c for c in customers.fields if c.name == "email")
        assert [email.name] in customers.unique_keys

    async def test_non_unique_column_stays_false(self, workspace: Path) -> None:
        storage, _, _ = await _setup(workspace)
        customers = await storage.get_dataset("customers", data_source="ds")
        assert customers is not None
        region = next(c for c in customers.fields if c.name == "region")
        assert [region.name] not in customers.unique_keys

    async def test_pk_column_marked_primary_key_not_redundant_unique(
        self, workspace: Path
    ) -> None:
        storage, _, _ = await _setup(workspace)
        customers = await storage.get_dataset("customers", data_source="ds")
        assert customers is not None
        id_col = next(c for c in customers.fields if c.name == "id")
        assert id_col.name in customers.primary_key
        # primary_key is the canonical marker — unique is NOT redundantly stamped.
        assert [id_col.name] not in customers.unique_keys

    def test_expression_index_is_not_a_single_column_claim(self) -> None:
        """A unique EXPRESSION index must not collapse to a solo-unique claim.

        Members reflect as ``None``, so compacting them would turn unique
        ``(email, lower(name))`` into a bogus claim on ``email``.
        """
        keys = _base_keys(_KeysInspector(indexes=[
            # (email, <expression>) — unique on the PAIR, not on email.
            {"unique": True, "column_names": ["email", None]},
            # A genuine single-column unique index.
            {"unique": True, "column_names": ["slug"]},
            # Non-unique index is ignored entirely.
            {"unique": False, "column_names": ["region"]},
        ]))
        assert keys.unique_key_sets == [["slug"]]

    def test_partial_unique_index_is_not_a_uniqueness_claim(self) -> None:
        """A predicate-filtered unique index constrains only matching rows.

        The soft-delete pattern: `UNIQUE INDEX ... WHERE deleted_at IS NULL`.
        """

        keys = _base_keys(_KeysInspector(indexes=[
            {
                "unique": True,
                "column_names": ["email"],
                "dialect_options": {"postgresql_where": "deleted_at IS NULL"},
            },
            {"unique": True, "column_names": ["slug"]},
            # An empty predicate is not a predicate.
            {
                "unique": True,
                "column_names": ["ref"],
                "dialect_options": {"postgresql_where": None},
            },
        ]))
        assert keys.unique_key_sets == [["slug"], ["ref"]]


class _CaseFoldingDialect(SqliteDialect):
    """Snowflake-like: reports unquoted identifiers normalised to lowercase."""

    def normalize_reflected_name(self, name: str) -> str:
        return name.lower() if name.upper() == name else name


class _CrossSchemaFkClient:
    """Client double: every table has an ``id`` PK and an FK into the ``archive`` schema."""

    datasource = DatasourceConfig(name="ds", type="postgres")

    async def reflect_table_keys(self, location: TableLocation) -> TableKeys:
        return TableKeys(
            primary_key=["id"],
            foreign_keys=[ReflectedForeignKey(
                columns=["customer_id"],
                referred_schema="archive",  # NOT the ingested schema
                referred_table="customers",
                referred_columns=["id"],
            )],
        )

    async def default_schema(self) -> str | None:
        return None


class TestCrossSchemaFk:
    """A cross-schema FK has no dataset to bind to and must not be guessed."""

    def test_case_folding_dialect_matches_normalised_schema(self) -> None:
        fk = {"referred_table": "customers", "referred_schema": "slayer_test_ab12"}
        assert _is_cross_schema_fk(fk, "SLAYER_TEST_AB12", dialect=_CaseFoldingDialect()) is False

    def test_case_folding_dialect_still_skips_another_schema(self) -> None:
        fk = {"referred_table": "customers", "referred_schema": "archive"}
        assert _is_cross_schema_fk(fk, "SLAYER_TEST_AB12", dialect=_CaseFoldingDialect()) is True

    def test_case_sensitive_dialect_compares_verbatim(self) -> None:
        fk = {"referred_table": "customers", "referred_schema": "myschema"}
        assert _is_cross_schema_fk(fk, "MYSCHEMA", dialect=PostgresDialect()) is True

    def test_cross_schema_fk_is_skipped(self) -> None:
        fk = {
            "referred_table": "customers",
            "referred_schema": "other",
            "constrained_columns": ["customer_id"],
            "referred_columns": ["id"],
        }
        assert _is_cross_schema_fk(fk, "public") is True

    def test_same_schema_fk_is_kept(self) -> None:
        fk = {"referred_table": "customers", "referred_schema": "public"}
        assert _is_cross_schema_fk(fk, "public") is False

    def test_null_referred_schema_is_kept(self) -> None:
        # Same-schema FKs commonly report referred_schema=None.
        fk = {"referred_table": "customers", "referred_schema": None}
        assert _is_cross_schema_fk(fk, "public") is False

    def test_schemaless_backend_is_kept(self) -> None:
        # SQLite and friends have no schema at all.
        fk = {"referred_table": "customers", "referred_schema": None}
        assert _is_cross_schema_fk(fk, None) is False

    def test_default_schema_ingest_still_skips_cross_schema(self) -> None:
        """Ingesting the default schema passes schema=None, so the fallback to
        default_schema_name is what stops a cross-schema FK slipping through.
        """
        fk = {"referred_table": "customers", "referred_schema": "archive"}
        assert _is_cross_schema_fk(fk, None, "public") is True

    def test_default_schema_ingest_keeps_same_schema_fk(self) -> None:
        fk = {"referred_table": "customers", "referred_schema": "public"}
        assert _is_cross_schema_fk(fk, None, "public") is False

    def test_explicit_target_schema_is_skipped_when_ingest_schema_unknown(
        self,
    ) -> None:
        """Fail safe: an explicit target schema we cannot confirm is skipped."""
        fk = {"referred_table": "customers", "referred_schema": "archive"}
        assert _is_cross_schema_fk(fk, None, None) is True
        # Also with neither the ingested schema nor a default available.
        assert _is_cross_schema_fk(fk, None) is True

    def test_absent_referred_schema_is_always_kept(self) -> None:
        # No explicit target schema -> nothing to disagree with, at any
        # combination of ingested/default schema.
        fk = {"referred_table": "customers", "referred_schema": None}
        assert _is_cross_schema_fk(fk, None, None) is False
        assert _is_cross_schema_fk(fk, "public", None) is False
        assert _is_cross_schema_fk(fk, None, "public") is False

    def test_explicit_schema_wins_over_default(self) -> None:
        fk = {"referred_table": "customers", "referred_schema": "archive"}
        assert _is_cross_schema_fk(fk, "archive", "public") is False

    async def test_cross_schema_fk_excluded_from_generated_joins(self) -> None:
        """End-to-end: the wrong same-named table is not joined to."""
        joins = await _generate_relationships(
            client=cast(SqlClient, _CrossSchemaFkClient()), source_table="orders", schema="public",
            table_set={"orders", "customers"},
        )
        assert joins == []


class TestBasePkReadContract:
    """The base PK read tolerates any inspector result shape: no PK, never a bogus key-set."""

    @pytest.mark.parametrize(
        ("result", "expected"),
        [
            (None, []),
            (["not", "a", "mapping"], []),
            (RuntimeError("boom"), []),
            ({"constrained_columns": ["id"]}, ["id"]),
            # A bare string must NOT split into characters (``list("id")``).
            ({"constrained_columns": "id"}, []),
        ],
    )
    def test_pk_result_is_normalized(self, result: object, expected: list[str]) -> None:
        keys = _base_keys(_KeysInspector(pk=result))
        assert keys.primary_key == expected
        assert keys.unique_key_sets == []


class TestPartialIndexPredicateIsNeverEvaluated:
    """`ColumnElement.__bool__` raises; the predicate must be inspected without ``bool()``."""

    class _Raising:
        def __bool__(self):
            raise TypeError("Boolean value of this clause is not defined")

    def test_index_with_raising_predicate_is_partial_not_fatal(self) -> None:
        keys = _base_keys(_KeysInspector(indexes=[
            {
                "unique": True,
                "column_names": ["email"],
                "dialect_options": {"postgresql_where": self._Raising()},
            },
            {"unique": True, "column_names": ["slug"]},
        ]))
        # Partial (skipped), and the index read did not fail as a whole.
        assert keys.unique_key_sets == [["slug"]]

    def test_empty_or_absent_predicate_is_not_partial(self) -> None:
        keys = _base_keys(_KeysInspector(indexes=[
            {"unique": True, "column_names": ["a"], "dialect_options": {"postgresql_where": "   "}},
            {"unique": True, "column_names": ["b"], "dialect_options": {}},
            {"unique": True, "column_names": ["c"]},
        ]))
        assert keys.unique_key_sets == [["a"], ["b"], ["c"]]
