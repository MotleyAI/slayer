"""Shared server seed SQL: existing backends stay byte-identical; Trino, BigQuery and Spark get typed literals."""

from __future__ import annotations

import hashlib
from datetime import date

import pytest

from tests import _dev2000_fixtures as zones
from tests import _dev2018_fixtures as logical_types
from tests import _dev2101_fixtures as grammar
from tests import _dev2120_fixtures as library
from tests import _dev2457_fixtures as windows
from tests._dev1737_fixtures import DT, server_seed_statements, server_table_statements, sql_literal
from tests._dev2137_fixtures import assignments_statements
from tests._list_mixed_numbers import mixed_numbers_statements
from tests.integration import _dev2458_matrix as percentiles
from tests.integration._consecutive_periods_calendar import seed_statements as calendar_statements
from tests.integration._dev2015_server import server_statements

_TODAY = date(2024, 7, 1)


def _digest(statements: list[str]) -> str:
    return hashlib.sha256("\n".join(statements).encode()).hexdigest()


def _spine_seed(backend: str) -> list[str]:
    """The time-spine server seed's statements, without the ``transitions`` table appended after it."""
    return [s for s in server_statements(backend) if "transitions" not in s]


@pytest.mark.parametrize("backend,digest", [
    ("postgres", "c75b24464cd3c8cbea4801478da2065e4050a0ff81c04b81009f0235ce69dbc6"),
    ("mysql", "4cb027f29bfd29d4eacbc15fa39cfd6454df319ca9eb92c2b4f3fdd7c002f2a9"),
    ("clickhouse", "eaf9c697558d2990dc91adb5c6541e9b97b2aae4d4838d6ccba7fe7a16d7d568"),
    ("tsql", "89fb1ec46e12c5923816ac9d14c028a43f65040fab93d34aa70e7f5c055218f5"),
])
def test_date_matrix_seed_unchanged(backend: str, digest: str) -> None:
    assert _digest(server_seed_statements(backend, today=_TODAY)) == digest


@pytest.mark.parametrize("backend,digest", [
    ("postgres", "0b0e994f4b44f7b41191c7a1768419bdc0007c114271d724c15a591d1155b815"),
    ("mysql", "de6748f58b85a5e7e57d142537d86f2266407be5f89d0f9ad81b7214d325ff22"),
    ("clickhouse", "2d95668ee52dea0b4ca51db653116a000c8f333045eea8b51654b080253d02ce"),
    ("tsql", "7834b1a1e35ad38de7816d7c7e79c21003f54837a5a0e2ea0a73d144da1f23de"),
])
def test_time_spine_seed_unchanged(backend: str, digest: str) -> None:
    assert _digest(_spine_seed(backend)) == digest


@pytest.mark.parametrize("kwargs,digest", [
    ({}, "cea62cdbfa144accecd12969e2255470883fdc02b82b22424ea3601685c753bc"),
    ({"timestamp_type": "DATETIME"}, "95842339b9127738b9a67d19022b44e0650834798f5022ad6a7caaf7aff47bb3"),
    ({"timestamp_type": "DATETIME2"}, "bc1762d9c3eb8a93b9b2c360be0253126c1db1872159503148ff8fad5fe5edb0"),
    (
        {
            "date_type": "Date", "timestamp_type": "DateTime", "int_type": "Int32",
            "text_type": "String", "float_type": "Float64",
            "table_options": "ENGINE = MergeTree() ORDER BY id",
        },
        "864e250c704c001aa596e60079d3a6720fbc9f491286c47c53e07ed6c468e818",
    ),
])
def test_calendar_seed_unchanged(kwargs: dict, digest: str) -> None:
    assert _digest(calendar_statements(**kwargs)) == digest


#: group → (statements for a backend, backend → digest of the seed SQL before Spark seeding was added).
_UNCHANGED = {
    "date_matrix": (lambda b: server_seed_statements(b, today=_TODAY), {
        "trino": "d563fa3a097fd70b3bae236f4c19c479306e69708cd3ff62e6470f4a59b544c0",
        "snowflake": "cca6215bcb9519859b5e960b358a642c48e3c9c9c19874c339c6a04659efe849",
        "bigquery": "17e2b773a7391212d94ced2f33ab41bf53fcf8f11ace82d51782c8a2a0c8d5af",
    }),
    "time_spine": (_spine_seed, {
        "trino": "62374df6bedbec6d057f9983278bc950261ccd1fdde2c26d12c6ad8c95f1b4fd",
        "snowflake": "5cfd5cad5c8bcb6244e10f39aa35850295227c7448f1fbc7048b124bf5e77aaa",
        "bigquery": "031a2dbc901eb0a12cacb3e915b95a9595f05feb1b18a14d048553cb870d1866",
    }),
    "logical_types": (logical_types.server_statements, {
        "postgres": "772732dce326604565e63ffbb899474a4a4109b37b7becaf734b7bd65c33c7cd",
        "mysql": "046cfeb8ec563e5c0da9156e2aab2b6d0bb2af35c238fbbf23a953a405029e03",
        "clickhouse": "c90188e96675f084d8c007dd2f7d776d6db0b1d91136eba1017f83b90b89bef6",
        "tsql": "8cb31f392f909e4e33a77f773ce52b267fd92782c631c2013a12216982199513",
        "trino": "f816dc5969055ae9af4f9c79c3a5e65dc3e473f0a559d9a322e8c9d5550ab533",
        "snowflake": "9f6852a702827d9d3f5acb3e1fddcb31f3191e010c0ad78116b684111a035076",
        "bigquery": "ecf8bb07bc004221f08cbe8da40f1d0c537c5a208692e6e435ee2e794a6cfd36",
    }),
    "windows": (windows.server_statements, {
        "postgres": "57c4d8d8c3c55ff961b5be4305306fc8086d1e1cb4bd51152f5173a9ab5e7bb2",
        "mysql": "6d65e84bcc66a0b69fbf84675e14b3fc5447432e764e7b801d37e5628cfafb70",
        "clickhouse": "702474f43b4f88bb7ade3f1f990ecaafb1c84c9babdd87267681fdad9603648d",
        "tsql": "9312d39351988ae4d4e05e7b203ee77ea4d167ef7fd30c6d9ceb93814bd5721f",
        "trino": "f172f5d75e6e797a3850ff5c5e6250ec3cee5c05bdeb26adf1ff9cc5f0e30735",
        "snowflake": "53b1ade964340c9d16fde91e9956ce62e087e2abf04c50dd27c03d373487e55c",
        "bigquery": "f01aab868294296111307d1acd2040998d237764350f29aba315294b99e67f0f",
    }),
    "percentiles": (lambda b: percentiles.statements(dialect=b), {
        "postgres": "1be8acb52c757c02341406f6c7b94a08d48b9092c614d790fbf7ae9365dc741c",
        "mysql": "1be8acb52c757c02341406f6c7b94a08d48b9092c614d790fbf7ae9365dc741c",
        "clickhouse": "101482b9f3491867f62d8a7f4d7861ab64385d3e20ceee4aee6d3c03b886de7c",
        "tsql": "72d4f0f2212e6a1228ecade1b279b9a652d35c1bb8f4b49ac47e9a91bc300425",
        "trino": "09a54ce2399c3e3d40cfaf15432d5d7f9fb247370f3aba896953b013d98dcfd5",
        "snowflake": "e57f91540d55df21a9be2d62d8c1aaa39ee09f8446fc108df9cd78580f690ce8",
        "bigquery": "549f0c9def956e0c51de13efad2bd35f5c1d1f3cca98462425e30dfcc5541d3b",
    }),
    "library": (lambda b: library.server_table_statements(library.LIB, dialect=b), {
        "postgres": "18306d4b446bf72ade68da95602046b3ce1765ae53ddf50d66b8f7318c8d57f3",
        "mysql": "31eb48e0fb88c32700c75de2a7619e1ddcfd0f50485698b2bd3c9fc7d1ae2915",
        "clickhouse": "3ed359d37a5d79ac613491138138c269df3764fd4ac724174aa059d2439b58ac",
        "tsql": "df3eb0812ee2ea845eb8f0b4463ac46c9e242dbfcef4678df70c3d3e802f96fb",
        "trino": "ebcc91c277fdfa33af18e6a5c1aad0ec54cd8a44069a93f4d10c6612c7127260",
        "snowflake": "b29156a8dfcedc3c8f2c015452aaab9030c8745651d17fbee15868895d685b46",
        "bigquery": "5d8b489da2fa23b8f970cf37deee8c211111ac8acb13e3913586b6fd0698c123",
    }),
    "contractors": (lambda b: library.contractors_statements(dialect=b), {
        "postgres": "aa9bc8b3c9006fef4b7c57de20dbf07441d9c3c94ba98c123d26b6e0fb18c704",
        "trino": "0a84d088c56bb39e52a4581973af70e6ee00079abc548c6d2a71729987d57103",
        "clickhouse": "4e973ff6b21c4dd768d059593aec8a30625ded63b55c35177f6a972b0707ed4d",
        "bigquery": "898be6d6c9b50a80712d2ee2394954ccc1f246be38480b73e2d90b93b4cf61e8",
        "snowflake": "6e3d94df7f57434fcfde75657c29495039f1335f958685668890b70f821a1c80",
    }),
    "mixed_numbers": (lambda b: mixed_numbers_statements(dialect=b), {
        "postgres": "7de9f515ade3150a252b2c87f85395e8afdf104b7ce585c96c3e0b3f6304f8be",
        "trino": "21d2671fc72d2ab8cf859ddea4a2beddc1dfc21381964405f4802e27ac896c03",
        "clickhouse": "5c9ea55f991c0d19188c74d894cdca339d8246d6ecfef9adb5e7f7a924e975fb",
        "bigquery": "3de3dff6d3c99b9ea64924d4a60dc889a9c349e470064d61a5feed0659fdb082",
        "snowflake": "a1e0d2d9850b2b0f24334becb6e57356f66e40437d74eb3727d1af5e87d80a5a",
    }),
    "assignments": (lambda b: assignments_statements(dialect=b), {
        "postgres": "9c4737175efd4ed54857425716dbcfd116df37536e0d9b7317e6454a9734956d",
        "trino": "9c4737175efd4ed54857425716dbcfd116df37536e0d9b7317e6454a9734956d",
        "clickhouse": "4bfff3d45376c475ae04f2090942a179413bc4009e308eb65efe1aeaf49d4373",
        "bigquery": "2e260ee5c4844b7a460313a810070ece6432376ec7e36043e6dbc30b90201867",
        "snowflake": "d28cd5f0527603ae06513ccb26f94baecedee87b4b14c3a97365a1b2a4e48230",
    }),
    "grammar_ddl": (grammar.ddl, {
        "sqlite": "3a48c6c0061dd3c50c244a2e46e892df81916e306124a94e35be367cdcc63d17",
        "duckdb": "1e013b925bb285ed9fc904ccab9eb90629cfdbab404a6ac68a5a30c0eda082e6",
        "postgres": "f45dead8d17d22b2c07729f035331a292f08941b16a46caaabdb2c15786d43bb",
        "tsql": "66c5f89fffab7e7df72cc32377609bc2882763517c82877fca4f371b5330d10c",
        "mysql": "5c57041ca96ee234b8dac9fe555afb78538eab414c818a3bd768f833bf003835",
    }),
}


@pytest.mark.parametrize("group,backend", [(g, b) for g, (_, digests) in _UNCHANGED.items() for b in digests])
def test_seed_unchanged_by_spark_seeding(group: str, backend: str) -> None:
    statements, digests = _UNCHANGED[group]
    assert _digest(statements(backend)) == digests[backend]


def test_default_literal_still_doubles_quotes() -> None:
    assert sql_literal("O'Brien") == "'O''Brien'"
    assert sql_literal("C:\\x") == "'C:\\x'"


def test_spark_seed_uses_spark_types_and_typed_temporals() -> None:
    create, insert = server_table_statements(DT, backend="spark")
    assert create == (
        "CREATE TABLE dt (id INT, d1 DATE, d2 DATE, t1 TIMESTAMP_NTZ, t2 TIMESTAMP_NTZ, n DOUBLE) USING parquet"
    )
    assert insert.startswith(
        "INSERT INTO dt VALUES (1, DATE '2024-01-31', DATE '2024-02-01', "
        "TIMESTAMP_NTZ '2024-01-31 23:59:00', TIMESTAMP_NTZ '2024-02-01 00:01:00', 2.7)"
    )


def test_spark_literals_escape_with_backslashes() -> None:
    """``''`` reads as one quote on Spark 4.1+ and as nothing on Spark 3.5; ``\\'`` is a quote on both."""
    assert sql_literal("O'Brien", backslashes=True) == "'O\\'Brien'"
    assert sql_literal("C:\\x", backslashes=True) == "'C:\\\\x'"
    orders = next(s for s in grammar.spark_statements() if s.startswith("INSERT INTO orders"))
    assert "'O\\'Brien'" in orders
    assert "''" not in orders
    assert "'C:\\\\temp'" in orders
    lib = library.server_table_statements(library.LIB, dialect="spark")[1]
    assert "'paid\\nlate'" in lib
    assert "'c:\\\\x1'" in lib


def test_spark_grammar_seed_has_no_keys_and_typed_temporals() -> None:
    statements = grammar.spark_statements()
    creates = [s for s in statements if s.startswith("CREATE TABLE")]
    assert len(creates) == 3
    assert all(s.endswith(" USING parquet") and "PRIMARY KEY" not in s for s in creates)
    assert "created_at TIMESTAMP_NTZ, order_date DATE" in creates[0]
    assert "`Region` STRING" in creates[1]
    orders = next(s for s in statements if s.startswith("INSERT INTO orders"))
    assert "TIMESTAMP_NTZ '2024-01-05 10:00:00', DATE '2024-01-05', '2024-12-25'" in orders


def test_spark_list_seeds_cast_array_constructors() -> None:
    create, insert = library.contractors_statements(dialect="spark")
    assert "skills ARRAY<STRING>" in create
    assert "scores ARRAY<INT>" in create
    assert create.endswith(" USING parquet")
    assert "CAST(ARRAY('sql', NULL) AS ARRAY<STRING>)" in insert
    assert "CAST(ARRAY() AS ARRAY<INT>)" in insert
    create, insert = mixed_numbers_statements(dialect="spark")
    assert create == "CREATE TABLE mixed (id INT, scores ARRAY<INT>, prices ARRAY<DOUBLE>) USING parquet"
    assert "(1, CAST(ARRAY(2, 3) AS ARRAY<INT>), CAST(ARRAY(2.0) AS ARRAY<DOUBLE>))" in insert
    assert assignments_statements(dialect="spark")[0].endswith(" USING parquet")


def test_spark_percentile_seed_types_dates() -> None:
    create, insert, *_ = percentiles.statements(dialect="spark")
    assert create == ("CREATE TABLE pq (id INT, grp STRING, grp2 STRING, amount INT, price DECIMAL(10,2), "
                      "label STRING, sold_on DATE) USING parquet")
    assert "(1, 'a', 'x', 10, 10.00, 'pear', DATE '2024-01-05')" in insert


def test_spark_zone_seed_stores_instants_as_utc() -> None:
    create, insert, marks_create, marks_insert = zones.spark_statements()
    assert create == (
        "CREATE TABLE orders (id INT, amount DOUBLE, ordered_at TIMESTAMP_NTZ, paid_at TIMESTAMP, "
        "local_slot TIMESTAMP_NTZ, order_day DATE, created_raw TIMESTAMP_NTZ) USING parquet"
    )
    assert insert.startswith(
        "INSERT INTO orders VALUES (1, 10.0, TIMESTAMP_NTZ '2025-01-01 03:30:00', "
        "TIMESTAMP '2025-01-01 03:30:00+00:00', TIMESTAMP_NTZ '2025-01-01 09:00:00', DATE '2025-01-01', "
        "TIMESTAMP_NTZ '2025-01-01 03:30:00')"
    )
    assert insert == zones.spark_orders_insert(zones.ROWS)
    assert marks_create == "CREATE TABLE marks (marked_at TIMESTAMP_NTZ, label STRING) USING parquet"
    assert "(TIMESTAMP_NTZ '2025-01-01 03:30:00', 'first')" in marks_insert


def test_trino_seed_uses_trino_types_and_typed_temporals() -> None:
    create, insert = server_table_statements(DT, backend="trino")
    assert create == (
        "CREATE TABLE dt (id INTEGER, d1 DATE, d2 DATE, t1 TIMESTAMP(6), t2 TIMESTAMP(6), n DOUBLE)"
    )
    assert insert.startswith(
        "INSERT INTO dt VALUES (1, DATE '2024-01-31', DATE '2024-02-01', "
        "TIMESTAMP '2024-01-31 23:59:00', TIMESTAMP '2024-02-01 00:01:00', 2.7)"
    )
    assert "(7, NULL, DATE '2024-01-01', NULL, TIMESTAMP '2024-01-01 00:00:00', 3.0)" in insert


def test_bigquery_seed_types_timestamps_as_datetime_literals() -> None:
    create, insert = server_table_statements(DT, backend="bigquery")
    assert create == "CREATE TABLE dt (id INT64, d1 DATE, d2 DATE, t1 DATETIME, t2 DATETIME, n FLOAT64)"
    assert insert.startswith(
        "INSERT INTO dt VALUES (1, DATE '2024-01-31', DATE '2024-02-01', "
        "DATETIME '2024-01-31 23:59:00', DATETIME '2024-02-01 00:01:00', 2.7)"
    )


def test_trino_seed_keeps_text_dates_untyped() -> None:
    insert = next(s for s in server_seed_statements("trino", today=_TODAY) if s.startswith("INSERT INTO orders"))
    assert ", 'x')" in insert
    assert ", '2024-03-01')" in insert


def test_calendar_seed_typed_temporals() -> None:
    _, insert = calendar_statements(typed_temporals=True)
    assert "(1, 'month', 1, DATE '2024-01-15', TIMESTAMP '2024-01-15 13:45:00')" in insert
