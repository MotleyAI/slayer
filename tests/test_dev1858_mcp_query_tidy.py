"""The MCP ``query`` tool is a thin ``engine.execute`` wrapper.

Spec: openspec/changes/dev-1858-tidy-up-mcp-query-tools/specs/mcp/query-tool.
One polymorphic ``query`` argument (string / object / list) mirroring the
engine's accepted union, plus only the execution-wrapper arguments; the
``query_nested`` tool and the per-field arguments are retired.
"""

import json
from typing import Any

import pytest
from mcp.server.mcpserver.exceptions import ToolError

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.mcp.server import create_mcp_server
from slayer.storage.sqlite_conn import transaction
from slayer.storage.yaml_storage import YAMLStorage
from tests import _dev1836_fixtures as fx
from tests._engine_helpers import seeded_exec_engine
from tests._saved_query_refinement_fixtures import BY_REGION_MONTH, build_refine_storage, month

RETIRED_ARGS = {
    "source_model", "measures", "dimensions", "filters", "time_dimensions",
    "order", "limit", "offset", "whole_periods_only", "strict",
    "distinct_dimension_values",
}
UNIFIED_ARGS = {"query", "sql", "variables", "parameters", "data_source", "refine", "show_sql", "dry_run", "explain",
                "format", "conformance", "result_binding"}


def _is_object_shaped(schema: dict) -> bool:
    """A JSON-schema node that resolves to an object: inline ``type: object``,
    a ``$ref`` to a model def, or a union with such a branch."""
    if schema.get("type") == "object" or "$ref" in schema:
        return True
    return any(
        _is_object_shaped(b) for b in (schema.get("anyOf") or schema.get("oneOf") or [])
    )


def _seed_orders_db(db_path: str) -> None:
    """6-row ``orders`` table: 3 distinct statuses (completed x3, pending x2,
    cancelled x1) so dim-only dedup is observable in the row count."""
    with transaction(db_path) as conn:
        conn.execute(
            "CREATE TABLE orders (id INTEGER PRIMARY KEY, status TEXT NOT NULL, "
            "amount REAL NOT NULL, created_at TEXT NOT NULL)"
        )
        conn.executemany(
            "INSERT INTO orders VALUES (?, ?, ?, ?)",
            [
                (1, "completed", 100.0, "2025-01-15"),
                (2, "completed", 200.0, "2025-01-20"),
                (3, "pending", 50.0, "2025-02-10"),
                (4, "cancelled", 75.0, "2025-02-15"),
                (5, "completed", 300.0, "2025-03-05"),
                (6, "pending", 25.0, "2025-03-20"),
            ],
        )


@pytest.fixture
async def orders_server(tmp_path):
    """MCP server over a live SQLite ``orders`` dataset plus a query-backed
    ``qb_by_status`` dataset. ``status`` carries a label so the run-by-name
    result exposes dimension attribute metadata."""
    db_path = str(tmp_path / "orders.db")
    _seed_orders_db(db_path)
    storage = YAMLStorage(base_dir=str(tmp_path / "store"))
    await storage.save_datasource(
        DatasourceConfig(name="ds", type="sqlite", database=db_path)
    )
    await storage.save_dataset(SlayerDataset(
        name="orders", source="orders", data_source="ds",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.FLOAT),
            DatasetField(name="status", expression="status", datatype=DataType.STRING, label="Order Status"),
            DatasetField(name="amount", expression="amount", datatype=DataType.FLOAT),
            DatasetField(name="created_at", expression="created_at", datatype=DataType.DATETIME),
        ], primary_key=['id'],
    ))
    await storage.save_dataset(SlayerDataset(
        name="qb_by_status", data_source="ds",
        source_queries=[SlayerQuery.model_validate({
            "population": "orders",
            "dimensions": ["orders.status"],
            "metrics": [{"metric": "sum(orders.amount)"}],
        })],
    ))
    return create_mcp_server(storage=storage)


async def _call(server, *, name: str = "query", **arguments: Any) -> str:
    content_blocks = (await server.call_tool(name=name, arguments=arguments)).content
    return content_blocks[0].text


def _rows(out: str) -> list:
    """Extract the data rows from strict json output. With
    attributes/warnings folded into the payload, json output is a single
    ``json.loads``-able value: a bare array, or a ``{"data", "warnings"?,
    "attributes"?}`` envelope once either is present."""
    decoded = json.loads(out)
    return decoded["data"] if isinstance(decoded, dict) else decoded


# ---------------------------------------------------------------------------
# 1.1 — schema regression
# ---------------------------------------------------------------------------


class TestQueryToolSchema:
    async def test_exposes_only_the_unified_arguments(self, orders_server) -> None:
        tools = {t.name: t for t in await orders_server.list_tools()}
        schema = tools["query"].input_schema
        assert set(schema.get("properties", {})) == UNIFIED_ARGS
        # None is required: exactly one of `query` and `sql` is checked on the call.
        assert set(schema.get("required", [])) == set()
        for retired in RETIRED_ARGS:
            assert retired not in schema.get("properties", {}), retired

    async def test_query_argument_accepts_string_object_and_array(
        self, orders_server,
    ) -> None:
        """Structural, not substring: the union must keep a string branch, an
        object branch (inline ``type: object`` or a ``$ref`` model), and an
        array-of-objects branch — so it fails if any input form regresses (e.g.
        the list narrowing to ``list[str]``)."""
        tools = {t.name: t for t in await orders_server.list_tools()}
        q_schema = tools["query"].input_schema["properties"]["query"]
        branches = q_schema.get("anyOf") or q_schema.get("oneOf") or [q_schema]
        assert any(b.get("type") == "string" for b in branches), q_schema
        assert any(_is_object_shaped(b) for b in branches), q_schema
        array_branches = [b for b in branches if b.get("type") == "array"]
        assert array_branches, q_schema
        # The list form is a list of query OBJECTS, not list[str].
        assert any(
            _is_object_shaped(b.get("items", {})) for b in array_branches
        ), q_schema

    async def test_no_query_nested_tool_registered(self, orders_server) -> None:
        names = {t.name for t in await orders_server.list_tools()}
        assert "query_nested" not in names
        assert "query" in names


# ---------------------------------------------------------------------------
# 1.2 — input dispatch (str / dict / list), mirroring engine.execute
# ---------------------------------------------------------------------------


class TestQueryDispatch:
    async def test_dict_runs_a_single_query(self, orders_server) -> None:
        out = await _call(
            orders_server,
            query={
                "population": "orders",
                "metrics": [{"metric": "count(orders.*)"}],
                "dimensions": ["orders.status"],
            },
            format="json",
        )
        rows = _rows(out)
        assert isinstance(rows, list)
        assert len(rows) == 3  # three distinct statuses

    async def test_list_runs_a_two_stage_dag(self, orders_server) -> None:
        out = await _call(
            orders_server,
            query=[
                {
                    "name": "monthly",
                    "population": "orders",
                    "metrics": [{"metric": "sum(orders.amount)"}],
                    "time_dimensions": [
                        {"field": "orders.created_at", "granularity": "month"},
                    ],
                },
                {"population": "monthly", "metrics": [{"metric": "count(monthly.*)"}]},
            ],
            dry_run=True,
        )
        assert "SQL:" in out
        assert "COUNT(" in out.upper()

    async def test_query_backed_string_runs_by_name(self, orders_server) -> None:
        out = await _call(orders_server, query="qb_by_status", format="json")
        rows = _rows(out)
        assert isinstance(rows, list)
        assert len(rows) == 3  # grouped by the three distinct statuses
        # Result keys keep the underlying dataset prefix; totals sum to 750.0.
        assert sum(float(r["orders.amount_sum"]) for r in rows) == pytest.approx(750.0)

    async def test_non_query_backed_string_raises_not_query_backed(
        self, orders_server,
    ) -> None:
        """A bare table-backed dataset name is exact engine string semantics:
        it raises the engine's 'not query-backed' error (which names the
        ``source_model=`` remedy), not a silent wrap."""
        with pytest.raises(ToolError) as ei:
            await _call(orders_server, query="orders")
        message = str(ei.value)
        assert "not query-backed" in message
        assert "population='orders'" in message

    async def test_empty_list_is_rejected(self, orders_server) -> None:
        with pytest.raises(ToolError, match="non-empty"):
            await _call(orders_server, query=[])

    async def test_object_honors_order_and_limit(self, orders_server) -> None:
        """``order``/``limit``/``offset`` are retired as tool arguments; they now
        live inside the query object and still shape the result."""
        out = await _call(
            orders_server,
            query={
                "population": "orders",
                "dimensions": ["orders.status"],
                "metrics": [{"metric": "count(orders.*)"}],
                "order": [{"field": "count(orders.*)", "direction": "desc"}],
                "limit": 1,
            },
            format="json",
        )
        rows = _rows(out)
        assert len(rows) == 1  # limit honored
        # Ordered by count desc → 'completed' (3) is the top group.
        assert rows[0]["orders.status"] == "completed"


# ---------------------------------------------------------------------------
# 1.3 — in-query control fields (to_many_handling / distinct_dimension_values)
# ---------------------------------------------------------------------------


class TestInQueryControlFields:
    async def test_distinct_dimension_values_false_in_json_returns_raw_rows(
        self, orders_server,
    ) -> None:
        out = await _call(
            orders_server,
            query={
                "population": "orders",
                "dimensions": ["orders.status"],
                "distinct_dimension_values": False,
            },
            format="json",
        )
        rows = _rows(out)
        assert isinstance(rows, list)
        assert len(rows) == 6  # raw rows, no dedup


@pytest.fixture
async def broadcast_server():
    """MCP server over the cross-dataset fixture, where an implicit-grain
    broadcast warns in the default mode and errors under in-query
    ``to_many_handling='error'``."""
    async with seeded_exec_engine(dialect="sqlite", seed=fx._seed_sqlite, datasets=fx.dev1836_datasets()) as (engine, _):
        yield create_mcp_server(storage=engine.storage)


_BROADCAST_QUERY = {
    "population": "orders",
    "dimensions": ["orders.status"],
    "metrics": [
        {"metric": "sum(orders.amount)", "alias": "m"},
        {"metric": "sum(customers.spend)", "alias": "cm"},
    ],
}


class TestInQueryErrorMode:
    async def test_error_mode_in_json_errors_on_broadcast(
        self, broadcast_server,
    ) -> None:
        with pytest.raises(ToolError, match="cardinality|unique|status"):
            await _call(
                broadcast_server,
                query={**_BROADCAST_QUERY, "to_many_handling": "error"},
            )

    async def test_default_mode_returns_rows_with_warning(
        self, broadcast_server,
    ) -> None:
        """Lenient mode: the broadcast is a warning, not an error. JSON output
        carrying warnings is the ``{"data": [...], "warnings": [...]}`` shape."""
        out = await _call(broadcast_server, query=_BROADCAST_QUERY, format="json")
        payload = json.loads(out)
        assert isinstance(payload, dict)
        assert payload["data"]      # rows returned, not an error
        assert payload["warnings"]  # broadcast surfaced as a warning


# ---------------------------------------------------------------------------
# 1.4 — execution wrappers and output shaping on the new shape
# ---------------------------------------------------------------------------


class TestExecutionWrappers:
    async def test_runtime_variables_override_in_query_variables(
        self, orders_server,
    ) -> None:
        """Runtime ``variables=`` wins over the query json's own ``variables``."""
        out = await _call(
            orders_server,
            query={
                "population": "orders",
                "metrics": [{"metric": "count(orders.*)"}],
                "filter": ["orders.status == '{s}'"],
                "variables": {"s": "pending"},
            },
            variables={"s": "completed"},
            dry_run=True,
        )
        assert "SQL:" in out
        assert "completed" in out
        assert "pending" not in out

    async def test_dry_run_returns_sql_only(self, orders_server) -> None:
        out = await _call(
            orders_server,
            query={
                "population": "orders",
                "dimensions": ["orders.status"],
                "metrics": [{"metric": "count(orders.*)"}],
            },
            dry_run=True,
        )
        assert out.startswith("SQL:")
        # No result rows: the status data values only appear in executed output,
        # never in the generated SQL.
        for value in ("completed", "pending", "cancelled"):
            assert value not in out

    async def test_explain_returns_sql_and_plan(self, orders_server) -> None:
        out = await _call(
            orders_server,
            query={"population": "orders", "metrics": [{"metric": "count(orders.*)"}]},
            explain=True,
        )
        assert "SQL:" in out
        assert "Query Plan:" in out

    async def test_show_sql_prefixes_results(self, orders_server) -> None:
        out = await _call(
            orders_server,
            query={"population": "orders", "metrics": [{"metric": "count(orders.*)"}]},
            show_sql=True,
        )
        assert out.startswith("SQL:")
        assert "orders._count" in out

    async def test_invalid_format_is_rejected_naming_all_valid_formats(
        self, orders_server,
    ) -> None:
        with pytest.raises(ToolError) as ei:
            await _call(
                orders_server,
                query={"population": "orders", "metrics": [{"metric": "count(orders.*)"}]},
                format="xml",
            )
        message = str(ei.value)
        for valid in ("json", "csv", "markdown"):
            assert valid in message

    async def test_format_is_case_insensitive(self, orders_server) -> None:
        """The spec requires case-insensitive format handling; ``JSON`` works."""
        out = await _call(
            orders_server,
            query={
                "population": "orders",
                "dimensions": ["orders.status"],
                "metrics": [{"metric": "count(orders.*)"}],
            },
            format="JSON",
        )
        assert isinstance(_rows(out), list)

    async def test_attributes_block_appended_on_run_by_name(
        self, orders_server,
    ) -> None:
        """Regression: the old run-by-name branch skipped the attributes block;
        unified output appends it whenever the result carries attribute
        metadata (here the labeled ``status`` dimension). The block is the
        tail of the output."""
        out = await _call(orders_server, query="qb_by_status")
        assert "Dimension attributes:" in out
        # The populated block ends the output (the label is its last line).
        assert out.rstrip().endswith("Order Status")


@pytest.fixture
async def refine_server(tmp_path):
    """MCP server over the saved-query refinement fixtures."""
    return create_mcp_server(storage=await build_refine_storage(str(tmp_path)))


class TestRunByNameRefine:
    """``query(query="<saved>", refine={...})`` (spec: mcp/query-tool)."""

    async def test_refine_schema_is_object_shaped(self, refine_server) -> None:
        tools = {t.name: t for t in await refine_server.list_tools()}
        assert _is_object_shaped(tools["query"].input_schema["properties"]["refine"])
        assert "refine" in (tools["query"].description or "")

    async def test_refined_run(self, refine_server) -> None:
        out = await _call(refine_server, query="monthly_revenue", refine={"dimensions": ["orders.region"]}, format="json")
        assert {(r["orders.region"], month(r["orders.ordered_at"])): r["revenue"] for r in _rows(out)} == (
            BY_REGION_MONTH
        )

    async def test_refine_with_variables(self, refine_server) -> None:
        out = await _call(
            refine_server, query="revenue_by_status", refine={"metrics": ["count(orders.*)"]},
            variables={"status": "refunded"}, format="json",
        )
        assert _rows(out) == [{"orders.region": "US", "revenue": 40.0, "orders._count": 1}]

    @pytest.mark.parametrize("query", [
        {"population": "orders", "metrics": ["count(orders.*)"]},
        [{"name": "a", "population": "orders", "dimensions": ["orders.region"]}, {"population": "a", "dimensions": ["a.region"]}],
    ], ids=["object", "list"])
    async def test_refine_with_non_name_is_ignored(self, refine_server, query: Any) -> None:
        refined = json.loads(await _call(refine_server, query=query, refine={"dimensions": ["orders.region"]},
                                         format="json"))
        plain = json.loads(await _call(refine_server, query=query, format="json"))
        assert refined["data"] == (plain["data"] if isinstance(plain, dict) else plain)
        assert [w["kind"] for w in refined["warnings"]] == ["ignored_argument"]
        assert "refine" in json.dumps(refined["warnings"])

    async def test_empty_refine_with_non_name_is_ignored(self, refine_server) -> None:
        query = {"population": "orders", "metrics": ["count(orders.*)"]}
        refined = json.loads(await _call(refine_server, query=query, refine={}, format="json"))
        assert [w["kind"] for w in refined["warnings"]] == ["ignored_argument"]

    async def test_conflict_surfaces_as_error(self, refine_server) -> None:
        with pytest.raises(ToolError, match="revenue"):
            await _call(refine_server, query="monthly_revenue",
                        refine={"metrics": [{"metric": "count(orders.*)", "alias": "revenue"}]})
