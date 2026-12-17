"""Spec: facade/bi-corpora › A captured BI corpus is answered as the tool needs; facade/discovery › SQLAlchemy reflects a
table, pgjdbc's key queries."""

from __future__ import annotations

import re
from collections.abc import Iterator

import pytest
import sqlglot
from sqlglot import exp

from tests.facade._bi_corpus import (
    CORPORA,
    NOT_PINNED,
    SCHEMA,
    Demo,
    Entry,
    Reply,
    describe,
    differential_holds,
    foreign_keys,
    load,
    primary_key,
    reads_measure,
    replay,
    same_pinned,
    served_demo,
)

ENTRIES = {corpus: load(corpus) for corpus in CORPORA}
EVERY_ENTRY = [entry for entries in ENTRIES.values() for entry in entries]
#: format_type's name for each type OID the catalog lists.
PG_TYPE_NAMES = {16: "boolean", 20: "bigint", 25: "text", 701: "double precision", 1700: "numeric", 1082: "date",
                 1083: "time without time zone", 1114: "timestamp without time zone"}
READ_ONLY = "25006"


@pytest.fixture(scope="module")
def demo(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Demo]:
    with served_demo(tmp_path_factory.mktemp("bi_corpora")) as running:
        yield running


def _ask(demo: Demo, sql: str) -> Reply:
    asked = Entry.model_validate({"id": "ask", "sql": sql, "protocol": "simple", "class": "catalog", "oracle": "clock"})
    reply = replay(demo.servers.pg_port, asked)
    assert reply.status == "rows", reply
    return reply


def _measures(demo: Demo) -> dict[str, list[str]]:
    rows = _ask(demo, "SELECT table_name, column_name FROM information_schema.columns WHERE column_kind = 'MEASURE' "
                      f"AND table_schema = '{SCHEMA}' ORDER BY table_name, ordinal_position").values
    held: dict[str, list[str]] = {}
    for table, column in rows:
        held.setdefault(table, []).append(column)
    return held


def _columns(demo: Demo, table: str) -> list[str]:
    return [name for (name,) in _ask(demo, "SELECT column_name FROM information_schema.columns WHERE "
                                           f"table_schema = '{SCHEMA}' AND table_name = '{table}' "
                                           "ORDER BY ordinal_position").values]


def _oid(demo: Demo, table: str) -> int:
    ((oid,),) = _ask(demo, "SELECT c.oid FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n "
                           f"ON n.oid = c.relnamespace WHERE n.nspname = '{SCHEMA}' AND c.relname = '{table}'").values
    return int(oid)


def _find(corpus: str, *needles: str) -> Entry:
    found = [e for e in ENTRIES[corpus] if all(n in e.sql for n in needles)]
    assert len(found) == 1, f"{len(found)} {corpus} entries hold {needles}"
    return found[0]


def _answer(demo: Demo, entry: Entry) -> Reply:
    reply = replay(demo.servers.pg_port, entry)
    assert reply.status == "rows", f"{entry.id}: {reply.status} {reply.sqlstate} {reply.message}"
    return reply


# --------------------------------------------------------------------------- #
# The fixtures
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("corpus", sorted(CORPORA))
def test_each_entry_is_one_distinct_tagged_statement(corpus: str) -> None:
    entries = ENTRIES[corpus]
    assert entries
    assert len({e.sql for e in entries}) == len(entries)
    assert len({e.id for e in entries}) == len(entries)
    for entry in entries:
        if entry.kind in ("noop", "empty"):
            assert (entry.oracle, entry.rows) == ("pinned", []), entry.id
        if entry.kind == "write":
            assert entry.oracle == "refused-25006", entry.id
        if entry.oracle == "differential":
            assert entry.kind == "data", entry.id
        assert (entry.protocol == "extended") == (corpus == "tableau"), entry.id


def test_a_differential_entry_reads_no_measure(demo: Demo) -> None:
    measures = _measures(demo)
    names = {name for columns in measures.values() for name in columns}
    differential = [e for e in EVERY_ENTRY if e.oracle == "differential"]
    assert differential
    reading = [e.id for e in differential if reads_measure(e.sql, measures=names, relations_with_measures=measures)]
    assert reading == []


def test_a_data_entry_reading_a_measure_is_pinned(demo: Demo) -> None:
    measures = _measures(demo)
    names = {name for columns in measures.values() for name in columns}
    data = [e for e in EVERY_ENTRY if e.kind == "data" and e.oracle != "clock"]
    unpinned = [e.id for e in data if e.oracle != "pinned"
                and reads_measure(e.sql, measures=names, relations_with_measures=measures)]
    assert unpinned == []


# --------------------------------------------------------------------------- #
# The golden: each entry's oracle, and its row description is its Describe
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("entry", EVERY_ENTRY, ids=lambda e: e.id)
def test_a_captured_statement_is_answered_by_its_oracle(demo: Demo, entry: Entry) -> None:
    reply = replay(demo.servers.pg_port, entry)
    if entry.oracle == "refused-25006":
        assert (reply.status, reply.sqlstate) == ("error", READ_ONLY), reply
        return
    assert reply.status != "error", f"{reply.sqlstate}: {reply.message}"
    if entry.kind == "empty":
        assert reply.status == "empty"
    elif entry.kind == "noop":
        assert reply.status == "command"
    elif entry.oracle == "pinned":
        assert reply.status == "rows"
        if entry.rows is None:
            pytest.fail(NOT_PINNED)
        assert same_pinned(entry, reply.text), f"pinned {entry.rows[:5]}, got {reply.text[:5]}"
    elif entry.oracle == "differential":
        assert reply.status == "rows"
        holds, why = differential_holds(demo.differential_db, entry.sql, reply.values)
        assert holds, why
    else:
        assert reply.status == "rows"


@pytest.mark.parametrize("entry", [e for e in EVERY_ENTRY if e.oracle != "refused-25006"], ids=lambda e: e.id)
def test_the_row_description_is_the_describe(demo: Demo, entry: Entry) -> None:
    described = describe(demo.servers.pg_port, entry)
    reply = replay(demo.servers.pg_port, entry)
    assert described.sqlstate is None, described
    assert (described.columns, described.type_oids) == (reply.columns, reply.type_oids)


# --------------------------------------------------------------------------- #
# Superset connects and reflects
# --------------------------------------------------------------------------- #
_CONDEF = re.compile(r'FOREIGN KEY \((?P<cols>[^)]*)\) REFERENCES (?:"?\w+"?\.)?"?(?P<target>\w+)"?\((?P<tcols>[^)]*)\)')


def _held_keys(rows: list[tuple[object, ...]]) -> set[tuple[tuple[str, ...], str, tuple[str, ...]]]:
    """SQLAlchemy's foreign-key query rows (``conname``, ``condef``, ``conschema``) as (columns, target, columns)."""
    held = set()
    for _, condef, _ in rows:
        match = _CONDEF.search(str(condef))
        assert match is not None, condef

        def split(text: str) -> tuple[str, ...]:
            return tuple(part.strip().strip('"') for part in text.split(","))

        held.add((split(match["cols"]), match["target"], split(match["tcols"])))
    return held


def _expected_keys(demo: Demo, table: str) -> set[tuple[tuple[str, ...], str, tuple[str, ...]]]:
    return {(k.columns, k.target, k.target_columns) for k in foreign_keys(demo.datasets) if k.table == table}


def test_superset_lists_the_schema_and_its_tables(demo: Demo) -> None:
    schemas = _answer(demo, _find("superset", "SELECT nspname FROM pg_namespace"))
    assert (SCHEMA,) in {tuple(r) for r in schemas.values}
    tables = _answer(demo, _find("superset", "c.relkind in ('r', 'p')"))
    assert {name for (name,) in tables.values} == set(demo.datasets)
    assert _answer(demo, _find("superset", "typname = 'hstore'")).values == []


@pytest.mark.parametrize("table", ["customers", "items", "loyalty_accounts", "orders", "products", "promotions",
                                   "regions", "stores", "supplies", "tweets"])
def test_superset_reflects_each_table(demo: Demo, table: str) -> None:
    oid = str(_oid(demo, table))
    columns = _answer(demo, _find("superset", "pg_catalog.format_type(a.atttypid", f"a.attrelid = {oid}"))
    types = {name: oid_ for name, oid_ in _ask(
        demo, f"SELECT attname, atttypid FROM pg_catalog.pg_attribute WHERE attrelid = {oid} AND attnum > 0").values}
    assert [row[0] for row in columns.values] == _columns(demo, table)
    assert [row[1] for row in columns.values] == [PG_TYPE_NAMES[int(types[row[0]])] for row in columns.values]
    key = _answer(demo, _find("superset", "ix.indisprimary\n", f"ix.indrelid = {oid}"))
    assert [name for (name,) in key.values] == primary_key(demo.datasets[table])
    references = _answer(demo, _find("superset", f"r.conrelid = {oid} AND", "r.contype = 'f'"))
    assert _held_keys(references.values) == _expected_keys(demo, table)
    for needles in (("ix.indisprimary = 'f'",), ("cons.conkey as key",), ("cons.contype = 'c'",),
                    ("pgd.objsubid = 0",)):
        _answer(demo, _find("superset", *needles, oid))


# --------------------------------------------------------------------------- #
# Superset charts and Tableau worksheets: each column keeps its alias
# --------------------------------------------------------------------------- #
def _aliases(sql: str) -> list[str] | None:
    """The outermost select list's names when every item is aliased, suffixed as result names are."""
    tree = sqlglot.parse_one(sql, read="postgres")
    if not isinstance(tree, exp.Select) or not all(isinstance(e, exp.Alias) for e in tree.expressions):
        return None
    names: list[str] = []
    for item in tree.expressions:
        name, seen = item.alias, {n.lower() for n in names}
        if name.lower() in seen:
            name = next(f"{item.alias}_{i}" for i in range(1, len(names) + 2) if f"{item.alias}_{i}".lower() not in seen)
        names.append(name)
    return names


ALIASED = [e for e in EVERY_ENTRY if e.kind == "data" and _aliases(e.sql)]


@pytest.mark.parametrize("entry", ALIASED, ids=lambda e: e.id)
def test_a_chart_column_is_named_by_its_alias(demo: Demo, entry: Entry) -> None:
    assert _answer(demo, entry).columns == _aliases(entry.sql)


def test_the_chart_shapes_are_captured() -> None:
    superset = " ".join(e.sql for e in ENTRIES["superset"] if e.kind == "data")
    for shape in ('"SUM(order_total)"', "TO_DATE('", "mme_inner__", "virtual_table", "HAVING", "SUM(total_revenue)",
                  "SELECT DISTINCT"):
        assert shape in superset, shape
    assert any(e.sql == "SELECT pg_backend_pid()" for e in ENTRIES["superset"])
    for grain in ("DAY", "WEEK", "MONTH", "QUARTER", "YEAR"):
        assert f"DATE_TRUNC('{grain}', ordered_at)" in superset, grain
    tableau = " ".join(e.sql for e in ENTRIES["tableau"] if e.kind == "data")
    for shape in ('"sum:order_total:ok"', '"TEMP(Domain)"', "CAST(TRUNC(EXTRACT(", "EXTRACT(DOW FROM",
                  "* INTERVAL '1 DAY'", "EXTRACT(EPOCH FROM", "IS NOT DISTINCT FROM", "__measure__",
                  '"Custom SQL Query"'):
        assert shape in tableau, shape


# --------------------------------------------------------------------------- #
# Tableau connects and discovers
# --------------------------------------------------------------------------- #
def test_tableau_reads_its_settings(demo: Demo) -> None:
    for entry in ENTRIES["tableau"]:
        if entry.kind == "noop":
            assert replay(demo.servers.pg_port, entry).status != "error", entry.id
    assert len(_answer(demo, _find("tableau", 'show "lc_collate"')).values) == 1
    ((setting,),) = _answer(demo, _find("tableau", "max_index_keys")).values
    assert int(setting) >= 1


def test_tableau_discovers_every_field_and_measure_column(demo: Demo) -> None:
    for table in ("orders", "customers"):
        entry = _find("tableau", f'SELECT *\nFROM "{SCHEMA}"."{table}"\nWHERE 1=0')
        described = describe(demo.servers.pg_port, entry)
        assert described.columns == _columns(demo, table)
        assert set(_measures(demo)[table]) <= set(described.columns)
        assert _answer(demo, entry).values == []


def test_tableau_temp_table_probes_are_writes(demo: Demo) -> None:
    writes = [e for e in ENTRIES["tableau"] if e.kind == "write"]
    assert {e.sql.split()[0].upper() for e in writes} == {"--", "CREATE", "DROP"}
    for entry in writes[:6]:
        reply = replay(demo.servers.pg_port, entry)
        assert (reply.status, reply.sqlstate) == ("error", READ_ONLY), entry.id


def test_tableau_empty_statement_gets_an_empty_query_response(demo: Demo) -> None:
    (entry,) = [e for e in ENTRIES["tableau"] if e.kind == "empty"]
    assert replay(demo.servers.pg_port, entry).status == "empty"


# --------------------------------------------------------------------------- #
# facade/discovery › SQLAlchemy reflects a table; pgjdbc's key queries
# --------------------------------------------------------------------------- #
def test_sqlalchemy_reflects_orders(demo: Demo) -> None:
    oid = str(_oid(demo, "orders"))
    columns = _answer(demo, _find("superset", "pg_catalog.format_type(a.atttypid", f"a.attrelid = {oid}"))
    by_name = {row[0]: row[1] for row in columns.values}
    assert by_name["ordered_at"] == "date"
    assert by_name["status"] == "text"
    assert by_name["order_count"] == "bigint"
    assert by_name["total_revenue"] == "double precision"
    key = _answer(demo, _find("superset", "ix.indisprimary\n", f"ix.indrelid = {oid}"))
    assert key.values == [("id",)]
    references = _answer(demo, _find("superset", f"r.conrelid = {oid} AND", "r.contype = 'f'"))
    assert (("customer_id",), "customers", ("id",)) in _held_keys(references.values)
    for needles in (("ix.indisprimary = 'f'",), ("cons.conkey as key",), ("cons.contype = 'c'",),
                    ("pgd.objsubid = 0",)):
        _answer(demo, _find("superset", *needles, oid))


def test_pgjdbc_reads_the_keys_of_orders(demo: Demo) -> None:
    primary = _answer(demo, _find("tableau", "_pg_expandarray", "ct.relname = 'orders'"))
    assert [row[1:] for row in primary.values] == [(SCHEMA, "orders", "id", 1, "orders_pkey")]
    imported = _answer(demo, _find("tableau", "con.contype = 'f'", "fkc.relname = 'orders'"))
    rows = [dict(zip([c.lower() for c in imported.columns], row)) for row in imported.values]
    assert {"pktable_name": "customers", "pkcolumn_name": "id", "fktable_name": "orders",
            "fkcolumn_name": "customer_id", "key_seq": 1, "pk_name": "customers_pkey"} in [
        {k: r[k] for k in ("pktable_name", "pkcolumn_name", "fktable_name", "fkcolumn_name", "key_seq", "pk_name")}
        for r in rows]
    assert {(r["fktable_name"], r["fkcolumn_name"], r["pktable_name"], r["pkcolumn_name"]) for r in rows} == {
        ("orders", c, k.target, t) for k in foreign_keys(demo.datasets) if k.table == "orders"
        for c, t in zip(k.columns, k.target_columns)}
    customers = _answer(demo, _find("tableau", "con.contype = 'f'", "fkc.relname = 'customers'"))
    assert customers.values == []


def test_the_derived_foreign_keys_follow_the_discovery_rules(demo: Demo) -> None:
    """The jaffle demo's keys as `facade/discovery` derives them."""
    keys = {(k.table, k.columns, k.target) for k in foreign_keys(demo.datasets)}
    assert ("orders", ("customer_id",), "customers") in keys
    assert ("loyalty_accounts", ("customer_id",), "customers") in keys
    assert not any(k[0] == "products" and k[2] == "promotions" for k in keys)
