"""The demo's loyalty programme and promotions (demo/jaffle-shop)."""

from __future__ import annotations

from pathlib import Path

import duckdb
import pytest

from slayer.async_utils import run_sync
from slayer.core.enums import DataType, RelationshipCardinality
from slayer.core.errors import UnsafeRelationshipInputError
from slayer.core.format import NumberFormatType
from slayer.core.models import DatasetField, DatasetRelationship, SlayerDataset
from slayer.database import engine_factory
from slayer.demo import jaffle_shop
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from slayer.osi.exporter import export_osi
from slayer.storage.yaml_storage import YAMLStorage

ORIGINAL_TABLES = {"customers", "orders", "items", "products", "regions", "stores", "supplies", "tweets"}
NEW_TABLES = {"loyalty_accounts", "promotions"}
NEW_ORPHAN_CHECKS = {
    "loyalty_accounts.customer_id->customers",
    "loyalty_accounts.referrer_id->customers",
    "loyalty_accounts.home_store_id->stores",
    "promotions.product_type->products",
}

# ``JAFFLE_SCHEMA_SQL`` before the loyalty programme and promotions.
EIGHT_TABLE_SCHEMA_SQL = """\
CREATE TABLE regions (id VARCHAR PRIMARY KEY, name VARCHAR NOT NULL);
CREATE TABLE customers (id VARCHAR PRIMARY KEY, name VARCHAR NOT NULL);
CREATE TABLE stores (
    id VARCHAR PRIMARY KEY, name VARCHAR NOT NULL, opened_at DATE NOT NULL, tax_rate DOUBLE NOT NULL,
    region_id VARCHAR NOT NULL REFERENCES regions(id)
);
CREATE TABLE products (
    sku VARCHAR PRIMARY KEY, name VARCHAR NOT NULL, type VARCHAR NOT NULL, price DECIMAL(12,2) NOT NULL,
    description VARCHAR NOT NULL, ingredients VARCHAR[]
);
CREATE TABLE orders (
    id VARCHAR PRIMARY KEY, customer_id VARCHAR NOT NULL REFERENCES customers(id), ordered_at DATE NOT NULL,
    store_id VARCHAR NOT NULL REFERENCES stores(id), subtotal DECIMAL(12,2) NOT NULL,
    tax_paid DECIMAL(12,2) NOT NULL, order_total DECIMAL(12,2) NOT NULL, status VARCHAR NOT NULL,
    item_skus VARCHAR[]
);
CREATE TABLE items (
    id VARCHAR PRIMARY KEY, order_id VARCHAR NOT NULL REFERENCES orders(id),
    sku VARCHAR NOT NULL REFERENCES products(sku)
);
CREATE TABLE supplies (
    id VARCHAR NOT NULL, name VARCHAR NOT NULL, cost DECIMAL(12,2) NOT NULL, perishable VARCHAR NOT NULL,
    sku VARCHAR NOT NULL REFERENCES products(sku), PRIMARY KEY (id, sku)
);
CREATE TABLE tweets (
    id VARCHAR PRIMARY KEY, user_id VARCHAR NOT NULL REFERENCES customers(id), tweeted_at DATE NOT NULL,
    content VARCHAR NOT NULL
);
"""


@pytest.fixture(autouse=True)
def _reset_engines():
    yield
    engine_factory.reset_cache()


def _datasets(storage: YAMLStorage) -> dict[str, SlayerDataset]:
    names = run_sync(storage.list_datasets(data_source=jaffle_shop.DEMO_NAME))
    loaded = {n: run_sync(storage.get_dataset(name=n, data_source=jaffle_shop.DEMO_NAME)) for n in names}
    return {n: m for n, m in loaded.items() if m is not None}


def _sql(storage: YAMLStorage, sql: str) -> list[tuple]:
    """``sql`` on the demo database, through the engine the queries use."""
    ds = run_sync(storage.get_datasource(jaffle_shop.DEMO_NAME))
    assert ds is not None
    with engine_factory.get_engine(ds).connect() as conn:
        return [tuple(r) for r in conn.exec_driver_sql(sql).fetchall()]


def _query(storage: YAMLStorage, query: dict) -> SlayerResponse:
    return SlayerQueryEngine(storage=storage).execute_sync(query)


def _table(resp: SlayerResponse) -> list[tuple]:
    return sorted((tuple(row[c] for c in resp.columns) for row in resp.data), key=repr)


def _promotion_relationships(products: SlayerDataset) -> list[DatasetRelationship]:
    return [r for r in products.relationships if r.to == "promotions"]


def _loyalty_tier(customers: SlayerDataset) -> list[DatasetField]:
    return [f for f in customers.fields if f.name == "loyalty_tier"]


def _setup(storage: YAMLStorage, store_dir: str) -> None:
    jaffle_shop.ensure_demo_datasource(storage, storage_path=store_dir, years=1)


def _build(db_path: Path) -> duckdb.DuckDBPyConnection:
    jaffle_shop.build_jaffle_shop(db_path=str(db_path), years=1)
    return duckdb.connect(str(db_path))


class TestTableSet:
    def test_the_demo_has_ten_tables(self) -> None:
        assert set(jaffle_shop.TABLE_NAMES) == ORIGINAL_TABLES | NEW_TABLES
        assert set(jaffle_shop.LOAD_ORDER) == ORIGINAL_TABLES | NEW_TABLES
        assert set(jaffle_shop.DEMO_ENRICHMENT) == ORIGINAL_TABLES | NEW_TABLES

    def test_discount_is_a_percent(self) -> None:
        discount = jaffle_shop.DEMO_ENRICHMENT["promotions"].fields["discount"]
        assert discount.format is not None
        assert discount.format.type is NumberFormatType.PERCENT


class TestStoredRelationships:
    def test_both_relationships_to_customers_are_stored_with_their_names(self, doc_demo_storage) -> None:
        accounts = _datasets(doc_demo_storage)["loyalty_accounts"]
        shapes = {(r.name, r.to, r.cardinality, tuple(map(tuple, r.column_pairs))) for r in accounts.relationships}
        assert shapes == {
            ("customer", "customers", RelationshipCardinality.ONE_TO_ONE, (("customer_id", "id"),)),
            ("referrer", "customers", RelationshipCardinality.MANY_TO_ONE, (("referrer_id", "id"),)),
        }

    def test_no_relationship_for_the_home_store(self, doc_demo_storage) -> None:
        datasets = _datasets(doc_demo_storage)
        assert not [r for r in datasets["loyalty_accounts"].relationships if "home_store_id" in r.from_columns]
        assert not [r for r in datasets["stores"].relationships if r.to == "loyalty_accounts"]

    def test_promotions_relate_to_products_many_to_many(self, doc_demo_storage) -> None:
        [rel] = _promotion_relationships(_datasets(doc_demo_storage)["products"])
        assert rel.name is None
        assert rel.cardinality is RelationshipCardinality.MANY_TO_MANY
        assert [tuple(p) for p in rel.column_pairs] == [("type", "product_type")]

    def test_stored_discount_is_a_percent(self, doc_demo_storage) -> None:
        discount = next(f for f in _datasets(doc_demo_storage)["promotions"].fields if f.name == "discount")
        assert discount.format is not None
        assert discount.format.type is NumberFormatType.PERCENT


class TestManyToMany:
    def test_reading_across_the_to_many_hop_is_refused(self, doc_demo_storage) -> None:
        with pytest.raises(UnsafeRelationshipInputError):
            _query(doc_demo_storage, {"metrics": ["sum(products.price * (1 - promotions.discount))"]})

    def test_promotions_count_by_product(self, doc_demo_storage) -> None:
        resp = _query(doc_demo_storage, {
            "population": "products", "metrics": ["count(promotions.*)"], "dimensions": ["products.name"]})
        expected = _sql(doc_demo_storage, (
            "SELECT p.name, count(pr.id) FROM products p LEFT JOIN promotions pr ON pr.product_type = p.type "
            "GROUP BY p.name"))
        assert _table(resp) == sorted(expected, key=repr)

    async def test_ossie_export_drops_it_with_a_report(self, doc_demo_storage) -> None:
        engine = SlayerQueryEngine(storage=doc_demo_storage)
        try:
            result = await export_osi(engine=engine, datasource=jaffle_shop.DEMO_NAME)
        finally:
            engine.close()
        dropped = [e for e in result.entries
                   if e.dataset_name == "products" and e.severity == "dropped" and e.category == "relationship"]
        assert len(dropped) == 1
        assert "many-to-many" in dropped[0].message
        assert "promotions" in dropped[0].message


class TestLoyaltyTier:
    def test_the_stored_field_reads_the_tier_through_customer(self, doc_demo_storage) -> None:
        [field] = _loyalty_tier(_datasets(doc_demo_storage)["customers"])
        assert field.expression == "customer.tier"
        assert field.datatype == DataType.STRING
        assert field.label
        assert field.description

    def test_tier_counts_sum_to_the_customers(self, doc_demo_storage) -> None:
        resp = _query(doc_demo_storage, {
            "population": "customers", "metrics": ["count(customers.*)"], "dimensions": ["customers.loyalty_tier"]})
        [(customers,)] = _sql(doc_demo_storage, "SELECT count(*) FROM customers")
        expected = _sql(doc_demo_storage, (
            "SELECT a.tier, count(*) FROM customers c LEFT JOIN loyalty_accounts a ON a.customer_id = c.id "
            "GROUP BY a.tier"))
        table = _table(resp)
        assert sum(n for _, n in table) == customers
        assert table == sorted(expected, key=repr)
        assert None in {tier for tier, _ in table}


class TestSetupAgain:
    def test_setup_again_keeps_the_field_the_relationship_and_their_edits(
        self, jaffle_generator, tmp_path: Path,
    ) -> None:
        store_dir = str(tmp_path / "store")
        storage = YAMLStorage(base_dir=store_dir)
        _setup(storage, store_dir)
        customers, products = (_datasets(storage)[n] for n in ("customers", "products"))
        _loyalty_tier(customers)[0].label = "My tier"
        _promotion_relationships(products)[0].description = "My promotions"
        run_sync(storage.save_dataset(customers))
        run_sync(storage.save_dataset(products))
        _setup(storage, store_dir)
        datasets = _datasets(storage)
        [field] = _loyalty_tier(datasets["customers"])
        [rel] = _promotion_relationships(datasets["products"])
        assert field.label == "My tier"
        assert rel.description == "My promotions"
        assert jaffle_generator.calls == 1

    def test_setup_restores_a_removed_field_and_relationship(self, jaffle_generator, tmp_path: Path) -> None:
        store_dir = str(tmp_path / "store")
        storage = YAMLStorage(base_dir=store_dir)
        _setup(storage, store_dir)
        customers, products = (_datasets(storage)[n] for n in ("customers", "products"))
        customers.fields = [f for f in customers.fields if f.name != "loyalty_tier"]
        products.relationships = [r for r in products.relationships if r.to != "promotions"]
        run_sync(storage.save_dataset(customers))
        run_sync(storage.save_dataset(products))
        _setup(storage, store_dir)
        datasets = _datasets(storage)
        assert len(_loyalty_tier(datasets["customers"])) == 1
        assert len(_promotion_relationships(datasets["products"])) == 1


class TestFreshBuild:
    def test_no_orphans_in_the_new_tables(self, jaffle_generator, tmp_path: Path) -> None:
        conn = _build(tmp_path / "demo.duckdb")
        try:
            report = jaffle_shop.verify(conn)
        finally:
            conn.close()
        assert all(report["row_counts"][t] > 0 for t in NEW_TABLES)
        assert NEW_ORPHAN_CHECKS <= set(report["fk_orphans"])
        assert all(report["fk_orphans"][check] == 0 for check in NEW_ORPHAN_CHECKS)

    def test_promotion_dates_follow_the_builds_years(self, jaffle_generator, tmp_path: Path) -> None:
        conn = _build(tmp_path / "demo.duckdb")
        try:
            [(first, last)] = conn.execute("SELECT min(ordered_at), max(ordered_at) FROM orders").fetchall()
            [(early, late)] = conn.execute("SELECT min(starts_at), max(ends_at) FROM promotions").fetchall()
            [(inverted,)] = conn.execute("SELECT count(*) FROM promotions WHERE starts_at > ends_at").fetchall()
        finally:
            conn.close()
        assert first <= early
        assert late <= last
        assert inverted == 0

    def test_loyalty_accounts_follow_the_seeding_recipe(self, jaffle_generator, tmp_path: Path) -> None:
        conn = _build(tmp_path / "demo.duckdb")
        try:
            [(customers, members, referred, tiers)] = conn.execute(
                "SELECT (SELECT count(*) FROM customers), count(*), count(referrer_id), count(DISTINCT tier) "
                "FROM loyalty_accounts").fetchall()
            [(off_first_order,)] = conn.execute(
                "SELECT count(*) FROM loyalty_accounts a WHERE NOT EXISTS (SELECT 1 FROM orders o "
                "WHERE o.customer_id = a.customer_id AND o.store_id = a.home_store_id AND o.ordered_at = a.joined_at "
                "AND o.ordered_at = (SELECT min(f.ordered_at) FROM orders f WHERE f.customer_id = a.customer_id))"
            ).fetchall()
            [(self_referred,)] = conn.execute(
                "SELECT count(*) FROM loyalty_accounts WHERE referrer_id = customer_id").fetchall()
            [(null_accounts,)] = conn.execute(
                "SELECT count(*) FROM loyalty_accounts "
                "WHERE tier IS NULL OR joined_at IS NULL OR home_store_id IS NULL").fetchall()
            [(bad_promotions,)] = conn.execute(
                "SELECT count(*) FROM promotions WHERE product_type IS NULL OR discount IS NULL "
                "OR starts_at IS NULL OR ends_at IS NULL OR discount <= 0 OR discount >= 1").fetchall()
        finally:
            conn.close()
        assert 0.25 <= members / customers <= 0.42
        assert 0.15 <= referred / members <= 0.35
        assert tiers >= 2
        assert off_first_order == 0
        assert self_referred == 0
        assert null_accounts == 0
        assert bad_promotions == 0


class TestEightTableDatabase:
    def test_an_eight_table_demo_database_is_rebuilt(
        self, jaffle_generator, jafgen_dir: str, tmp_path: Path,
    ) -> None:
        store_dir = str(tmp_path / "store")
        db_path = jaffle_shop.resolve_demo_db_path(store_dir)
        schema = tmp_path / "eight.sql"
        schema.write_text(EIGHT_TABLE_SCHEMA_SQL)
        conn = duckdb.connect(db_path)
        try:
            jaffle_shop.create_schema(conn, schema_path=str(schema))
            jaffle_shop.load_data(conn=conn, data_dir=jafgen_dir)
            jaffle_shop.write_demo_stamp(conn, jaffle_shop.current_demo_stamp(years=1))
        finally:
            conn.close()
        _setup(YAMLStorage(base_dir=store_dir), store_dir)
        engine_factory.reset_cache()
        with duckdb.connect(db_path, read_only=True) as built:
            tables = {t for (t,) in built.execute(
                "SELECT table_name FROM duckdb_tables() WHERE schema_name = 'main'").fetchall()}
        assert jaffle_generator.calls == 1
        assert tables == ORIGINAL_TABLES | NEW_TABLES


class TestBareReferences:
    @pytest.mark.parametrize(("query", "sql"), [
        ({"population": "orders", "metrics": ["count(orders.*)"], "dimensions": ["regions.name"]},
         "SELECT r.name, count(*) FROM orders o JOIN stores s ON o.store_id = s.id "
         "JOIN regions r ON s.region_id = r.id GROUP BY r.name"),
        ({"population": "orders", "metrics": ["count(orders.*)"], "dimensions": ["stores.regions.name"]},
         "SELECT r.name, count(*) FROM orders o JOIN stores s ON o.store_id = s.id "
         "JOIN regions r ON s.region_id = r.id GROUP BY r.name"),
        ({"population": "orders", "metrics": ["count(orders.*)"], "dimensions": ["customers.name"]},
         "SELECT c.name, count(*) FROM orders o JOIN customers c ON o.customer_id = c.id GROUP BY c.name"),
        ({"population": "tweets", "metrics": ["count(tweets.*)"], "dimensions": ["customers.name"]},
         "SELECT c.name, count(*) FROM tweets t JOIN customers c ON t.user_id = c.id GROUP BY c.name"),
    ], ids=["regions", "stores.regions", "orders.customers", "tweets.customers"])
    def test_bare_documented_references_resolve_as_before(self, doc_demo_storage, query: dict, sql: str) -> None:
        assert _table(_query(doc_demo_storage, query)) == sorted(_sql(doc_demo_storage, sql), key=repr)
