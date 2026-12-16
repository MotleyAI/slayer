"""Tests for the FastAPI server."""

import os
import shutil
import tempfile

import pytest
from fastapi.testclient import TestClient

from slayer.api.server import QueryRequest, create_app
from slayer.async_utils import run_sync
from slayer.core.enums import DataType
from slayer.core.errors import SchemaDriftError
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.database.client import SlayerSQLClient
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.storage.sqlite_conn import transaction
from slayer.storage.yaml_storage import YAMLStorage
from tests._saved_query_refinement_fixtures import BY_REGION_MONTH, month, populate_refine_storage, seed_sqlite


# `create_app` builds an MCP server (~2 s of MCPServer/pydantic schema gen)
# plus a FastAPI app, and the app captures the storage instance. Sharing
# both across the session and resetting the YAML files between tests
# avoids paying that cost on every test in this file.
@pytest.fixture(scope="session")
def _shared_storage():
    with tempfile.TemporaryDirectory() as tmpdir:
        yield YAMLStorage(base_dir=tmpdir)


@pytest.fixture(scope="session")
def _shared_client(_shared_storage: YAMLStorage) -> TestClient:
    app = create_app(storage=_shared_storage)
    return TestClient(app)


def _reset_yaml_storage(storage: YAMLStorage) -> None:
    # v4 nests datasets under ``models/<data_source>/``; recurse into
    # subdirectories instead of unlinking only top-level entries. Also
    # clears the ``priority.yaml`` written by ``set_datasource_priority``
    # so it doesn't leak between session-scoped tests (PR #92 thread #13).
    for sub in ("models", "datasources", "semantic_models"):
        d = os.path.join(storage.base_dir, sub)
        if os.path.isdir(d):
            for entry in os.listdir(d):
                path = os.path.join(d, entry)
                if os.path.isdir(path):
                    shutil.rmtree(path)
                else:
                    os.remove(path)
    priority_path = os.path.join(storage.base_dir, "priority.yaml")
    if os.path.exists(priority_path):
        os.remove(priority_path)


@pytest.fixture
def storage(_shared_storage: YAMLStorage) -> YAMLStorage:
    _reset_yaml_storage(_shared_storage)
    return _shared_storage


@pytest.fixture
def client(_shared_client: TestClient, storage: YAMLStorage) -> TestClient:
    # Depending on `storage` ensures the per-test reset runs first.
    return _shared_client


class TestHealth:
    def test_health(self, client: TestClient) -> None:
        resp = client.get("/health")
        assert resp.status_code == 200
        assert resp.json()["status"] == "ok"


class TestModels:
    def test_list_empty(self, client: TestClient) -> None:
        resp = client.get("/datasets")
        assert resp.status_code == 200
        assert resp.json() == []

    def test_create_and_get(self, client: TestClient) -> None:
        model = {
            "name": "orders",
            "sql_table": "public.orders",
            "data_source": "test",
            "fields": [
                {"name": "id", "expression": "id", "datatype": "number"},
                {"name": "revenue", "expression": "amount", "datatype": "number"},
            ],
        }
        resp = client.post("/datasets", json=model)
        assert resp.status_code == 200
        assert resp.json()["name"] == "orders"

        resp = client.get("/datasets/orders")
        assert resp.status_code == 200
        body = resp.json()
        assert body["name"] == "orders"
        assert len(body["fields"]) == 2

    def test_list_after_create(self, client: TestClient) -> None:
        client.post("/datasets", json={"name": "a", "sql_table": "t", "data_source": "test"})
        client.post("/datasets", json={"name": "b", "sql_table": "t", "data_source": "test"})
        resp = client.get("/datasets")
        names = sorted(m["name"] for m in resp.json())
        assert names == ["a", "b"]

    def test_list_includes_description(self, client: TestClient) -> None:
        client.post("/datasets", json={"name": "orders", "sql_table": "t", "data_source": "test", "description": "Order data"})
        resp = client.get("/datasets")
        entry = resp.json()[0]
        assert entry["name"] == "orders"
        assert entry["description"] == "Order data"

    def test_update(self, client: TestClient) -> None:
        client.post("/datasets", json={"name": "orders", "sql_table": "t", "data_source": "test"})
        client.put("/datasets/orders", json={"name": "orders", "sql_table": "t", "data_source": "test", "description": "Updated"})
        resp = client.get("/datasets/orders")
        assert resp.json()["description"] == "Updated"

    def test_delete(self, client: TestClient) -> None:
        client.post("/datasets", json={"name": "orders", "sql_table": "t", "data_source": "test"})
        resp = client.delete("/datasets/orders")
        assert resp.status_code == 200
        resp = client.get("/datasets/orders")
        assert resp.status_code == 404

    def test_delete_nonexistent(self, client: TestClient) -> None:
        resp = client.delete("/datasets/nonexistent")
        assert resp.status_code == 404

    def test_get_nonexistent(self, client: TestClient) -> None:
        resp = client.get("/datasets/nonexistent")
        assert resp.status_code == 404

    def test_hidden_model_excluded_from_list(self, client: TestClient) -> None:
        client.post("/datasets", json={"name": "visible", "sql_table": "t", "data_source": "test"})
        client.post("/datasets", json={"name": "secret", "sql_table": "t", "data_source": "test", "hidden": True})
        resp = client.get("/datasets")
        names = [m["name"] for m in resp.json()]
        assert "visible" in names
        assert "secret" not in names

    def test_hidden_columns_excluded_from_get(self, client: TestClient) -> None:
        model = {
            "name": "orders",
            "sql_table": "t",
            "data_source": "test",
            "fields": [
                {"name": "id", "expression": "id", "datatype": "number"},
                {"name": "internal_flag", "expression": "flag", "datatype": "string", "hidden": True},
                {"name": "revenue", "expression": "amount", "datatype": "number"},
                {"name": "secret_sum", "expression": "x", "datatype": "number", "hidden": True},
            ],
        }
        client.post("/datasets", json=model)
        resp = client.get("/datasets/orders")
        data = resp.json()
        col_names = [c["name"] for c in data["fields"]]
        assert col_names == ["id", "revenue"]

    def test_all_named_measures_returned_from_get(self, client: TestClient) -> None:
        """``DatasetMetric`` has no ``hidden`` field; every saved metric must come
        back from ``/datasets/{name}``.
        """
        model = {
            "name": "orders",
            "sql_table": "t",
            "data_source": "test",
            "fields": [{"name": "amount", "expression": "amount", "datatype": "number"}],
            "metrics": [
                {"name": "aov", "expression": "sum(amount) / count(*)"},
                {"name": "revenue", "expression": "sum(amount)"},
            ],
        }
        client.post("/datasets", json=model)
        resp = client.get("/datasets/orders")
        data = resp.json()
        names = [m["name"] for m in data["metrics"]]
        assert names == ["aov", "revenue"]


class TestDatasources:
    def test_list_empty(self, client: TestClient) -> None:
        resp = client.get("/datasources")
        assert len(resp.json()) == 0

    def test_create_and_list(self, client: TestClient) -> None:
        ds = {"name": "mydb", "type": "postgres", "host": "localhost"}
        resp = client.post("/datasources", json=ds)
        assert resp.status_code == 200

        resp = client.get("/datasources")
        entries = resp.json()
        assert len(entries) == 1
        assert entries[0]["name"] == "mydb"
        assert entries[0]["type"] == "postgres"

    def test_get_datasource(self, client: TestClient) -> None:
        ds = {
            "name": "mydb",
            "type": "bigquery",
            "password": "PASSWORD_SENTINEL",
            "connection_string": "bigquery://project",
            "credentials_json": '{"private_key": "PRIVATE_KEY_SENTINEL"}',
        }
        client.post("/datasources", json=ds)
        resp = client.get("/datasources/mydb")
        assert resp.status_code == 200
        data = resp.json()
        assert data["name"] == "mydb"
        assert data["password"] == "***"
        assert data["connection_string"] == "***"
        assert data["credentials_json"] == "***"

    def test_get_datasource_not_found(self, client: TestClient) -> None:
        resp = client.get("/datasources/nope")
        assert resp.status_code == 404

    def test_delete(self, client: TestClient) -> None:
        client.post("/datasources", json={"name": "mydb", "type": "postgres"})
        resp = client.delete("/datasources/mydb")
        assert resp.status_code == 200
        resp = client.get("/datasources")
        assert len(resp.json()) == 0

    def test_delete_nonexistent(self, client: TestClient) -> None:
        resp = client.delete("/datasources/nope")
        assert resp.status_code == 404

    def test_case_variant_name_returns_400(self, client: TestClient) -> None:
        resp = client.post(
            "/datasources", json={"name": "mydb", "type": "postgres"},
        )
        assert resp.status_code == 200
        resp = client.post(
            "/datasources", json={"name": "MyDB", "type": "postgres"},
        )
        assert resp.status_code == 400
        assert "differs only by case" in resp.json()["detail"]


class TestIngestEndpoint:
    """``POST /ingest`` translates user-correctable config errors into 422s.

    SQLAlchemy connect/auth/introspection failures already round-trip as
    422; non-SQLAlchemy ``ValueError``s raised before the driver is involved
    (e.g. unresolved ``${ENV_VAR}`` placeholder, malformed connection
    string) used to escape as 500. CodeRabbit thread #103/r3196378592.
    """

    def test_unresolved_env_var_returns_422(
        self, client: TestClient, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # Save a datasource whose database path references an undefined env
        # var. ``DatasourceConfig.resolve_env_vars()`` raises ValueError when
        # the var is missing — that's the path we want to catch.
        monkeypatch.delenv("DEV1361_NOT_SET", raising=False)
        resp = client.post(
            "/datasources",
            json={
                "name": "broken_ds",
                "type": "sqlite",
                "database": "${DEV1361_NOT_SET}",
            },
        )
        assert resp.status_code == 200

        resp = client.post("/ingest", json={"datasource": "broken_ds"})
        assert resp.status_code == 422
        body = resp.json()
        assert "broken_ds" in body["detail"]
        assert "DEV1361_NOT_SET" in body["detail"]

    def test_unknown_datasource_returns_404(self, client: TestClient) -> None:
        resp = client.post("/ingest", json={"datasource": "nope"})
        assert resp.status_code == 404


class TestQuery:
    def test_query_missing_model(self, client: TestClient) -> None:
        resp = client.post("/query", json={"population": "nonexistent", "metrics": [{"metric": "count(nonexistent.*)"}]})
        assert resp.status_code == 400

    def test_query_missing_datasource(self, client: TestClient, storage: YAMLStorage) -> None:
        run_sync(storage.save_dataset(SlayerDataset(
            name="orders",
            sql_table="t",
            data_source="missing_ds",
            fields=[DatasetField(name="revenue", expression="amount", datatype=DataType.FLOAT)],
        )))
        resp = client.post("/query", json={"population": "orders", "metrics": [{"metric": "sum(orders.revenue)"}]})
        assert resp.status_code == 400

    def test_query_schema_drift_returns_422(
        self, client: TestClient, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """SchemaDriftError subclasses SlayerError (a ValueError); the 422
        drift contract must not be swallowed by the generic 400 handler."""
        async def _raise_drift(self, *args, **kwargs):
            raise SchemaDriftError(
                datasets=["orders"], to_delete=[], original=RuntimeError("boom"),
            )

        monkeypatch.setattr(SlayerQueryEngine, "execute", _raise_drift)
        resp = client.post("/query", json={
            "population": "orders", "metrics": [{"metric": "count(orders.*)"}],
        })
        assert resp.status_code == 422
        assert resp.json()["detail"]["error"] == "schema_drift"

    def test_request_measures_payload_reaches_slayer_query(self) -> None:
        """The `metrics` key must be declared on QueryRequest so FastAPI keeps it."""
        req = QueryRequest.model_validate(
            {"population": "orders", "metrics": [{"metric": "count(orders.*)"}]}
        )
        slayer_query = SlayerQuery.model_validate(req.model_dump(exclude_none=True))
        assert slayer_query.metrics is not None
        assert len(slayer_query.metrics) == 1
        assert slayer_query.metrics[0].metric == "count(orders.*)"

    def test_request_accepts_bare_string_measures_and_dimensions(self) -> None:
        """Bare strings in ``metrics`` / ``dimensions`` (matching ``SlayerQuery``'s
        coercion and the docs / example READMEs) must pass FastAPI validation
        and lift to ``{"metric": ...}`` / ``{"field": ...}`` downstream."""
        req = QueryRequest.model_validate(
            {"population": "orders", "metrics": ["count(orders.*)"], "dimensions": ["orders.status"]}
        )
        slayer_query = SlayerQuery.model_validate(req.model_dump(exclude_none=True))
        assert slayer_query.metrics is not None
        assert slayer_query.metrics[0].metric == "count(orders.*)"
        assert slayer_query.dimensions is not None
        assert slayer_query.dimensions[0].field == "orders.status"

    def test_request_legacy_fields_payload_migrates(self) -> None:
        """Legacy v1 `fields` key flows through `extra='allow'` and SlayerQuery's v1→v2 migration."""
        req = QueryRequest.model_validate(
            {"population": "orders", "fields": [{"formula": "count(*)"}]}
        )
        slayer_query = SlayerQuery.model_validate(req.model_dump(exclude_none=True))
        assert slayer_query.metrics is not None
        assert len(slayer_query.metrics) == 1
        assert slayer_query.metrics[0].metric == "count(*)"


class TestQueryBackedModelsAPI:
    """REST surface for query-backed datasets — POST /datasets with source_queries
    and POST /query with run-by-name body shape.
    """

    def test_post_models_creates_query_backed_model(
        self, client: TestClient, storage: YAMLStorage
    ) -> None:
        # Set up upstream + a datasource so cache refresh succeeds at save time.
        run_sync(
            storage.save_datasource(DatasourceConfig(
                name="ds", type="sqlite", database=":memory:"
            ))
        )
        run_sync(
            storage.save_dataset(SlayerDataset(
                name="upstream", sql_table="t", data_source="ds",
                fields=[DatasetField(name="amount", expression="amount", datatype=DataType.FLOAT)],
            ))
        )
        resp = client.post("/datasets", json={
            "name": "qb_via_api",
            "data_source": "ds",
            "source_queries": [{
                "population": "upstream",
                "metrics": [{"metric": "sum(upstream.amount)"}],
                "dry_run": True,
            }],
            "query_variables": {},
        })
        assert resp.status_code == 200, resp.text
        # GET returns the dataset with source_queries + query_variables
        get_resp = client.get("/datasets/qb_via_api")
        assert get_resp.status_code == 200
        body = get_resp.json()
        assert "source_queries" in body
        assert body["source_queries"][0]["population"] == "upstream"

    def test_post_models_rejects_user_columns_on_query_backed(
        self, client: TestClient, storage: YAMLStorage
    ) -> None:
        run_sync(
            storage.save_datasource(DatasourceConfig(
                name="ds", type="sqlite", database=":memory:"
            ))
        )
        run_sync(
            storage.save_dataset(SlayerDataset(
                name="upstream", sql_table="t", data_source="ds",
                fields=[DatasetField(name="amount", expression="amount", datatype=DataType.FLOAT)],
            ))
        )
        resp = client.post("/datasets", json={
            "name": "qb_bad",
            "data_source": "ds",
            "source_queries": [{
                "population": "upstream",
                "metrics": [{"metric": "sum(upstream.amount)"}],
            }],
            "fields": [{"name": "x", "datatype": "string"}],
        })
        # 400 with "auto-generated" in detail
        assert resp.status_code == 400
        assert "auto-generated" in resp.text or "must not be supplied" in resp.text

    def test_post_query_run_by_name_rejects_extra_query_fields(
        self, client: TestClient
    ) -> None:
        resp = client.post("/query", json={
            "name": "some_dataset",
            "population": "other",
        })
        assert resp.status_code == 400
        assert "put query clauses in 'refine'" in resp.text

    def test_post_query_run_by_name_rejects_whole_periods_only(
        self, client: TestClient
    ) -> None:
        # Codex review of PR #67 (commit 73f69b0): the disallowed-field check
        # had forgotten ``whole_periods_only``. Silently ignoring it is the
        # worst possible behavior — this test pins the rejection.
        resp = client.post("/query", json={
            "name": "some_dataset",
            "whole_periods_only": True,
        })
        assert resp.status_code == 400
        assert "put query clauses in 'refine'" in resp.text

    def test_post_query_run_by_name_rejects_strict(
        self, client: TestClient
    ) -> None:
        # Run-by-name executes the stored backing query, which never sees a
        # request-level ``strict`` — rejecting beats silently dropping it.
        resp = client.post("/query", json={
            "name": "some_dataset",
            "strict": True,
        })
        assert resp.status_code == 400
        assert "put query clauses in 'refine'" in resp.text

    def test_post_query_run_by_name_requires_model(
        self, client: TestClient
    ) -> None:
        resp = client.post("/query", json={"name": "nonexistent"})
        assert resp.status_code == 400

    def test_post_query_either_name_or_source_model_required(
        self, client: TestClient
    ) -> None:
        resp = client.post("/query", json={})
        assert resp.status_code == 400


class TestRunByNameRefine:
    """``POST /query`` with ``refine`` next to ``name`` (spec: queries/saved-query-refinement)."""

    @pytest.fixture
    def seeded(self, storage: YAMLStorage, tmp_path) -> YAMLStorage:
        db_path = str(tmp_path / "seed.db")
        seed_sqlite(db_path)
        run_sync(populate_refine_storage(storage, db_path=db_path))
        return storage

    def test_refine_with_name(self, client: TestClient, seeded: YAMLStorage) -> None:
        resp = client.post("/query", json={"name": "monthly_revenue", "refine": {"dimensions": ["orders.region"]}})
        assert resp.status_code == 200, resp.text
        data = resp.json()["data"]
        assert {(r["orders.region"], month(r["orders.ordered_at"])): r["revenue"] for r in data} == BY_REGION_MONTH

    def test_refine_with_variables(self, client: TestClient, seeded: YAMLStorage) -> None:
        resp = client.post("/query", json={
            "name": "revenue_by_status", "refine": {"metrics": ["count(orders.*)"]}, "variables": {"status": "refunded"},
        })
        assert resp.status_code == 200, resp.text
        assert resp.json()["data"] == [{"orders.region": "US", "revenue": 40.0, "orders._count": 1}]

    def test_empty_refine_is_plain_run(self, client: TestClient, seeded: YAMLStorage) -> None:
        plain = client.post("/query", json={"name": "monthly_revenue", "dry_run": True})
        refined = client.post("/query", json={"name": "monthly_revenue", "refine": {}, "dry_run": True})
        assert refined.status_code == plain.status_code == 200
        assert refined.json()["sql"] == plain.json()["sql"]

    def test_refine_without_name(self, client: TestClient, seeded: YAMLStorage) -> None:
        resp = client.post("/query", json={"population": "orders", "refine": {"dimensions": ["orders.region"]}})
        assert resp.status_code == 400
        assert "'refine' requires 'name'" in resp.text

    def test_null_refine_without_name(self, client: TestClient, seeded: YAMLStorage) -> None:
        resp = client.post("/query", json={"population": "orders", "metrics": ["count(orders.*)"], "refine": None})
        assert resp.status_code == 400
        assert "'refine' requires 'name'" in resp.text

    @pytest.mark.parametrize("flat", [{"dimensions": ["orders.region"]}, {"limit": None}, {"population": None}])
    def test_flat_fields_next_to_name(self, client: TestClient, seeded: YAMLStorage, flat: dict) -> None:
        resp = client.post("/query", json={"name": "monthly_revenue", **flat})
        assert resp.status_code == 400
        assert "put query clauses in 'refine'" in resp.text

    def test_conflict_is_400(self, client: TestClient, seeded: YAMLStorage) -> None:
        resp = client.post("/query", json={
            "name": "monthly_revenue", "refine": {"metrics": [{"metric": "count(orders.*)", "alias": "revenue"}]},
        })
        assert resp.status_code == 400
        assert "revenue" in resp.text

    @pytest.mark.parametrize("refine", [{"bogus": 1}, {"population": "orders"}, {"limit": "many"}])
    def test_malformed_refine_is_422(self, client: TestClient, seeded: YAMLStorage, refine: dict) -> None:
        resp = client.post("/query", json={"name": "monthly_revenue", "refine": refine})
        assert resp.status_code == 422

    def test_openapi_shows_query_refinement(self, client: TestClient) -> None:
        schemas = client.get("/openapi.json").json()["components"]["schemas"]
        assert "QueryRefinement" in schemas
        assert {"dimensions", "metrics", "filters", "limit"} <= set(schemas["QueryRefinement"]["properties"])
        assert "population" not in schemas["QueryRefinement"]["properties"]


class TestQueryListBody:
    """POST /query accepts a multi-stage DAG via ``{"queries": [...]}``.

    Mirrors ``engine.execute(query=[...])`` and the MCP ``query`` tool's
    list form: earlier entries are named sub-queries, the last entry is the
    DAG root, order doesn't matter (engine auto-sorts), cycles and
    self-references are rejected with 400.
    """

    @staticmethod
    def _setup_orders(client: TestClient) -> None:
        # Use POST endpoints to keep storage state consistent with the client.
        resp = client.post("/datasources", json={
            "name": "ds_list", "type": "sqlite", "database": ":memory:",
        })
        assert resp.status_code in (200, 201), resp.text
        resp = client.post("/datasets", json={
            "name": "orders",
            "data_source": "ds_list",
            "sql_table": "orders",
            "fields": [
                {"name": "amount", "expression": "amount", "datatype": "Float"},
                {"name": "status", "expression": "status", "datatype": "String"},
                {"name": "customer_id", "expression": "customer_id", "datatype": "Float"},
            ],
        })
        assert resp.status_code in (200, 201), resp.text

    def test_two_stage_dag_dry_run(self, client: TestClient) -> None:
        """``{"queries": [stage1, stage2], "dry_run": true}`` runs through
        the engine list path and returns the generated SQL.
        """
        self._setup_orders(client)
        resp = client.post("/query", json={
            "queries": [
                {
                    "name": "by_customer",
                    "population": "orders",
                    "metrics": [{"metric": "sum(orders.amount)"}],
                    "dimensions": ["orders.customer_id"],
                },
                {
                    "population": "by_customer",
                    "metrics": [{"metric": "avg(by_customer.amount_sum)"}],
                },
            ],
            "dry_run": True,
        })
        assert resp.status_code == 200, resp.text
        body = resp.json()
        assert body["sql"] is not None
        assert "avg(" in body["sql"].lower()

    def test_out_of_order_dag_auto_sorts(self, client: TestClient) -> None:
        """Stages can be submitted in any order — the engine auto-sorts."""
        self._setup_orders(client)
        resp = client.post("/query", json={
            "queries": [
                # ``a`` depends on ``b`` but is defined first — auto-sort moves
                # ``b`` ahead so the SQL emits cleanly.
                {
                    "name": "a",
                    "population": "b",
                    "metrics": [{"metric": "avg(b.amount_sum)"}],
                },
                {
                    "name": "b",
                    "population": "orders",
                    "metrics": [{"metric": "sum(orders.amount)"}],
                    "dimensions": ["orders.customer_id"],
                },
                {
                    "population": "a",
                    "metrics": [{"metric": "max(a.amount_sum_avg)"}],
                },
            ],
            "dry_run": True,
        })
        assert resp.status_code == 200, resp.text
        assert "max(" in resp.json()["sql"].lower()

    def test_empty_queries_rejected(self, client: TestClient) -> None:
        resp = client.post("/query", json={"queries": []})
        assert resp.status_code == 400
        assert "non-empty" in resp.json()["detail"].lower()

    def test_cycle_rejected(self, client: TestClient) -> None:
        """A cycle between stages must surface as 400 with a cycle message."""
        self._setup_orders(client)
        resp = client.post("/query", json={
            "queries": [
                {"name": "a", "population": "b", "metrics": [{"metric": "sum(b.amount)"}]},
                {"name": "b", "population": "a", "metrics": [{"metric": "sum(a.amount)"}]},
                {"population": "orders", "metrics": [{"metric": "sum(orders.amount)"}]},
            ],
            "dry_run": True,
        })
        assert resp.status_code == 400
        assert "cycle" in resp.json()["detail"].lower()


class TestQueryInlineSourceModel:
    """POST /query refuses extension fields and inline datasets with 422, as the MCP ``query`` tool does."""

    @staticmethod
    def _setup_orders(client: TestClient) -> None:
        resp = client.post("/datasources", json={
            "name": "ds_inline", "type": "sqlite", "database": ":memory:",
        })
        assert resp.status_code in (200, 201), resp.text
        resp = client.post("/datasets", json={
            "name": "orders",
            "data_source": "ds_inline",
            "sql_table": "orders",
            "fields": [
                {"name": "amount", "expression": "amount", "datatype": "Float"},
            ],
        })
        assert resp.status_code in (200, 201), resp.text

    def test_inline_model_extension_dict(self, client: TestClient) -> None:
        self._setup_orders(client)
        resp = client.post("/query", json={
            "population": "orders",
            "extensions": [{
                "source_name": "orders",
                "columns": [
                    {"name": "double_amount", "expression": "amount * 2", "type": "DOUBLE"},
                ],
            }],
            "metrics": [{"metric": "sum(double_amount)"}],
            "dry_run": True,
        })
        assert resp.status_code == 422, resp.text
        assert "columns" in resp.text

    def test_inline_slayer_model_dict(self, client: TestClient) -> None:
        # Datasource only — table need not exist for dry_run.
        resp = client.post("/datasources", json={
            "name": "ds_adhoc", "type": "sqlite", "database": ":memory:",
        })
        assert resp.status_code in (200, 201), resp.text
        resp = client.post("/query", json={
            "population": {
                "name": "ad_hoc",
                "sql_table": "things",
                "data_source": "ds_adhoc",
                "columns": [{"name": "x", "expression": "x", "type": "DOUBLE"}],
            },
            "metrics": [{"metric": "sum(x)"}],
            "dry_run": True,
        })
        assert resp.status_code == 422, resp.text
        assert "inline" in resp.text.lower()


class TestOpenAPI400Documentation:
    """Endpoints that raise HTTPException(400) should declare it in OpenAPI
    so generated SDKs surface the error shape (Sonar S8415).
    """

    def test_query_endpoint_documents_400(self, client: TestClient) -> None:
        spec = client.get("/openapi.json").json()
        responses = spec["paths"]["/query"]["post"]["responses"]
        assert "400" in responses

    def test_post_models_documents_400(self, client: TestClient) -> None:
        spec = client.get("/openapi.json").json()
        responses = spec["paths"]["/datasets"]["post"]["responses"]
        assert "400" in responses

    def test_put_model_documents_400(self, client: TestClient) -> None:
        spec = client.get("/openapi.json").json()
        responses = spec["paths"]["/datasets/{name}"]["put"]["responses"]
        assert "400" in responses

    def test_get_model_documents_409(self, client: TestClient) -> None:
        """``GET /datasets/{name}`` raises 409 on AmbiguousDatasetError; declare it."""
        spec = client.get("/openapi.json").json()
        responses = spec["paths"]["/datasets/{name}"]["get"]["responses"]
        assert "409" in responses

    def test_delete_model_documents_409(self, client: TestClient) -> None:
        spec = client.get("/openapi.json").json()
        responses = spec["paths"]["/datasets/{name}"]["delete"]["responses"]
        assert "409" in responses

    def test_put_datasource_priority_documents_400(self, client: TestClient) -> None:
        spec = client.get("/openapi.json").json()
        responses = spec["paths"]["/datasources/priority"]["put"]["responses"]
        assert "400" in responses

    @pytest.mark.parametrize(
        ("path", "method"),
        [
            ("/datasets/{name}", "get"),
            ("/datasets/{name}", "delete"),
            ("/datasources/{name}", "get"),
            ("/datasources/{name}", "delete"),
        ],
    )
    def test_not_found_routes_document_404(self, client: TestClient, path: str, method: str) -> None:
        spec = client.get("/openapi.json").json()
        assert "404" in spec["paths"][path][method]["responses"]

    def test_post_query_run_by_name_dry_run_returns_sql_without_executing(
        self, client: TestClient, storage: YAMLStorage, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """``{"name": "m", "dry_run": true}`` must populate ``sql`` in the response
        without ever calling the SQL client.
        """
        run_sync(storage.save_datasource(
            DatasourceConfig(name="ds", type="sqlite", database=":memory:")
        ))
        run_sync(storage.save_dataset(SlayerDataset(
            name="upstream", sql_table="t", data_source="ds",
            fields=[DatasetField(name="amount", expression="amount", datatype=DataType.FLOAT)],
        )))
        # Save a query-backed dataset whose stage does NOT have dry_run set.
        setup_resp = client.post("/datasets", json={
            "name": "qb_dryrun",
            "data_source": "ds",
            "source_queries": [{
                "population": "upstream",
                "metrics": [{"metric": "sum(upstream.amount)"}],
            }],
        })
        assert setup_resp.status_code == 200, setup_resp.text

        execute_calls = 0
        real_execute = SlayerSQLClient.execute

        async def counting_execute(self, *a, **kw):
            nonlocal execute_calls
            execute_calls += 1
            return await real_execute(self, *a, **kw)

        monkeypatch.setattr(SlayerSQLClient, "execute", counting_execute)
        resp = client.post("/query", json={"name": "qb_dryrun", "dry_run": True})
        assert resp.status_code == 200, resp.text
        body = resp.json()
        assert body.get("sql") is not None
        assert "amount" in body["sql"].lower()
        assert execute_calls == 0, "dry_run=True must not execute SQL"


class TestSaveTimeSqlValidation:
    """``POST /datasets`` trial-executes a raw-``sql`` dataset against a
    reachable datasource; a rejection surfaces as HTTP 400 (ValueError→400)."""

    def _register_live_ds(self, client: TestClient, tmp_path) -> None:
        db_path = str(tmp_path / "live.db")
        with transaction(db_path) as conn:
            conn.executescript(
                "CREATE TABLE orders (id INTEGER PRIMARY KEY, amount REAL);"
                "INSERT INTO orders VALUES (1, 100.0);"
            )
        resp = client.post(
            "/datasources",
            json={"name": "livedb", "type": "sqlite", "database": db_path},
        )
        assert resp.status_code == 200

    def test_valid_sql_model_created_and_persisted(
        self, client: TestClient, tmp_path
    ) -> None:
        self._register_live_ds(client, tmp_path)
        resp = client.post("/datasets", json={
            "name": "good_dataset", "sql": "SELECT id FROM orders",
            "data_source": "livedb",
            "fields": [{"name": "id", "expression": "id", "datatype": "number"}],
        })
        assert resp.status_code == 200
        # Acknowledged AND retrievable — not a no-op 200.
        assert client.get("/datasets/good_dataset").status_code == 200

    def test_invalid_sql_model_returns_400(self, client: TestClient, tmp_path) -> None:
        self._register_live_ds(client, tmp_path)
        resp = client.post("/datasets", json={
            "name": "bad_dataset", "sql": "SELECT nope FROM ghosts",
            "data_source": "livedb",
            "fields": [{"name": "id", "expression": "id", "datatype": "number"}],
        })
        assert resp.status_code == 400
        assert client.get("/datasets/bad_dataset").status_code == 404

    def test_invalid_sql_update_returns_400_and_original_intact(
        self, client: TestClient, tmp_path
    ) -> None:
        self._register_live_ds(client, tmp_path)
        assert client.post("/datasets", json={
            "name": "upd", "sql": "SELECT id FROM orders",
            "data_source": "livedb",
            "fields": [{"name": "id", "expression": "id", "datatype": "number"}],
        }).status_code == 200
        resp = client.put("/datasets/upd", json={
            "name": "upd", "sql": "SELECT nope FROM ghosts",
            "data_source": "livedb",
            "fields": [{"name": "id", "expression": "id", "datatype": "number"}],
        })
        assert resp.status_code == 400
        assert client.get("/datasets/upd").json()["sql"] == "SELECT id FROM orders"
